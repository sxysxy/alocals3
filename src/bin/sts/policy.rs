use serde::{Deserialize, Deserializer};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Action {
    GetObject,
    PutObject,
    DeleteObject,
    ListBucket,
    CreateBucket,
}

impl Action {
    fn is_bucket_action(self) -> bool {
        matches!(self, Self::ListBucket | Self::CreateBucket)
    }
}

impl<'de> Deserialize<'de> for Action {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        match value.to_ascii_lowercase().as_str() {
            "s3:getobject" => Ok(Self::GetObject),
            "s3:putobject" => Ok(Self::PutObject),
            "s3:deleteobject" => Ok(Self::DeleteObject),
            "s3:listbucket" => Ok(Self::ListBucket),
            "s3:createbucket" => Ok(Self::CreateBucket),
            _ => Err(serde::de::Error::custom("Unsupported S3 policy action")),
        }
    }
}

#[derive(Clone, Copy, Deserialize)]
enum Effect {
    Allow,
    Deny,
}

pub(super) struct Policy(Vec<Statement>);

struct Statement {
    effect: Effect,
    actions: Vec<Action>,
    resources: Vec<Resource>,
    prefixes: Option<Vec<Pattern>>,
}

struct Resource {
    bucket: String,
    object: Option<Pattern>,
}

enum Pattern {
    Exact(String),
    Prefix(String),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct PolicyDocument {
    version: String,
    statement: OneOrMany<StatementDocument>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct StatementDocument {
    #[serde(rename = "Sid", default, deserialize_with = "present")]
    _sid: Option<String>,
    effect: Effect,
    action: OneOrMany<Action>,
    resource: OneOrMany<String>,
    #[serde(default, deserialize_with = "present")]
    condition: Option<ConditionDocument>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "PascalCase")]
struct ConditionDocument {
    #[serde(default, deserialize_with = "present")]
    string_equals: Option<PrefixDocument>,
    #[serde(default, deserialize_with = "present")]
    string_like: Option<PrefixDocument>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrefixDocument {
    #[serde(rename = "s3:prefix")]
    prefix: OneOrMany<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum OneOrMany<T> {
    One(T),
    Many(Vec<T>),
}

impl<T> OneOrMany<T> {
    fn into_vec(self) -> Vec<T> {
        match self {
            Self::One(value) => vec![value],
            Self::Many(values) => values,
        }
    }
}

// An omitted field is optional. A supplied null must never remove a restriction.
fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

impl Policy {
    pub(super) fn parse(text: &str) -> Result<Self, &'static str> {
        let document: PolicyDocument =
            serde_json::from_str(text).map_err(|_| "Unsupported or malformed IAM policy")?;
        if document.version != "2012-10-17" {
            return Err("Policy Version must be 2012-10-17");
        }
        let statements = document.statement.into_vec();
        if statements.is_empty() {
            return Err("Policy must contain at least one statement");
        }
        Ok(Self(
            statements
                .into_iter()
                .map(Statement::parse)
                .collect::<Result<_, _>>()?,
        ))
    }

    pub(super) fn allows(&self, action: Action, bucket: &str, target: &str) -> bool {
        let mut allowed = false;
        for statement in &self.0 {
            if statement.matches(action, bucket, target) {
                match statement.effect {
                    Effect::Deny => return false,
                    Effect::Allow => allowed = true,
                }
            }
        }
        allowed
    }
}

impl Statement {
    fn parse(document: StatementDocument) -> Result<Self, &'static str> {
        let actions = document.action.into_vec();
        let resources = document
            .resource
            .into_vec()
            .into_iter()
            .map(Resource::parse)
            .collect::<Result<Vec<_>, _>>()?;
        if actions.is_empty() || resources.is_empty() {
            return Err("Policy Action and Resource must be nonempty");
        }
        let bucket_action = actions.iter().any(|action| action.is_bucket_action());
        let object_action = actions.iter().any(|action| !action.is_bucket_action());
        if bucket_action != resources.iter().any(|resource| resource.object.is_none())
            || object_action != resources.iter().any(|resource| resource.object.is_some())
        {
            return Err("Policy Action and Resource types do not match");
        }
        let prefixes = if let Some(condition) = document.condition {
            if actions.iter().any(|action| *action != Action::ListBucket) {
                return Err("Policy Condition is supported only for s3:ListBucket statements");
            }
            Some(condition.parse()?)
        } else {
            None
        };
        Ok(Self {
            effect: document.effect,
            actions,
            resources,
            prefixes,
        })
    }

    fn matches(&self, action: Action, bucket: &str, target: &str) -> bool {
        self.actions.contains(&action)
            && self
                .resources
                .iter()
                .any(|resource| resource.matches(action, bucket, target))
            && self.prefixes.as_ref().is_none_or(|prefixes| {
                prefixes.iter().any(|prefix| match self.effect {
                    Effect::Allow => prefix.matches(target),
                    // A broader list would reveal keys below a denied prefix.
                    Effect::Deny => prefix.overlaps_prefix(target),
                })
            })
    }
}

impl Resource {
    fn parse(arn: String) -> Result<Self, &'static str> {
        const INVALID: &str = "Policy Resource must be a supported S3 bucket or object ARN";
        let resource = arn.strip_prefix("arn:aws:s3:::").ok_or(INVALID)?;
        let (bucket, object) = match resource.split_once('/') {
            Some((_, "")) => return Err(INVALID),
            Some((bucket, key)) => (bucket, Some(Pattern::parse(key, true)?)),
            None => (resource, None),
        };
        if bucket.is_empty()
            || bucket == "."
            || bucket == ".."
            || bucket.contains(':')
            || !valid_literal(bucket)
        {
            return Err(INVALID);
        }
        Ok(Self {
            bucket: bucket.to_owned(),
            object,
        })
    }

    fn matches(&self, action: Action, bucket: &str, target: &str) -> bool {
        self.bucket == bucket
            && match &self.object {
                None => action.is_bucket_action(),
                Some(pattern) => !action.is_bucket_action() && pattern.matches(target),
            }
    }
}

impl ConditionDocument {
    fn parse(self) -> Result<Vec<Pattern>, &'static str> {
        let (condition, allow_wildcard) = match (self.string_equals, self.string_like) {
            (Some(condition), None) => (condition, false),
            (None, Some(condition)) => (condition, true),
            _ => return Err("Policy Condition requires exactly one supported s3:prefix operator"),
        };
        let values = condition.prefix.into_vec();
        if values.is_empty() {
            return Err("Policy Condition s3:prefix must be nonempty");
        }
        values
            .iter()
            .map(|value| Pattern::parse(value, allow_wildcard))
            .collect()
    }
}

impl Pattern {
    fn parse(value: &str, allow_wildcard: bool) -> Result<Self, &'static str> {
        let prefix = value.strip_suffix('*').filter(|_| allow_wildcard);
        let literal = prefix.unwrap_or(value);
        if !valid_literal(literal) {
            return Err("Policy supports only literal patterns or one trailing wildcard");
        }
        Ok(match prefix {
            Some(value) => Self::Prefix(value.to_owned()),
            None => Self::Exact(value.to_owned()),
        })
    }

    fn matches(&self, target: &str) -> bool {
        match self {
            Self::Exact(value) => target == value,
            Self::Prefix(value) => target.starts_with(value),
        }
    }

    fn overlaps_prefix(&self, target: &str) -> bool {
        let value = match self {
            Self::Exact(value) | Self::Prefix(value) => value,
        };
        target.starts_with(value) || value.starts_with(target)
    }
}

#[cfg(test)]
#[test]
fn create_bucket_permission_is_scoped_to_the_named_bucket() -> Result<(), &'static str> {
    let document = r#"{
        "Version":"2012-10-17",
        "Statement":{
            "Effect":"Allow",
            "Action":"s3:CreateBucket",
            "Resource":"arn:aws:s3:::example"
        }
    }"#;
    let policy = Policy::parse(document)?;
    assert!(policy.allows(Action::CreateBucket, "example", ""));
    assert!(!policy.allows(Action::CreateBucket, "other-bucket", ""));
    assert!(!policy.allows(Action::ListBucket, "example", ""));
    assert!(!policy.allows(Action::PutObject, "example", "object"));
    assert!(Policy::parse(&document.replace(":::example", ":::example/*")).is_err());
    assert!(Policy::parse(&document.replace(
        "\"Effect\":\"Allow\",",
        r#""Effect":"Allow","Condition":{"StringLike":{"s3:prefix":"shared/*"}},"#,
    ))
    .is_err());
    Ok(())
}

fn valid_literal(value: &str) -> bool {
    !value.contains(['*', '?', '\\'])
        && !value.contains("${")
        && !value.chars().any(char::is_control)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(statements: &str) -> String {
        format!(r#"{{"Version":"2012-10-17","Statement":{statements}}}"#)
    }

    #[test]
    fn object_actions_match_bucket_and_key_and_deny_takes_precedence() -> Result<(), &'static str> {
        let policy = Policy::parse(&document(
            r#"[
                {
                    "Sid":"Project",
                    "Effect":"Allow",
                    "Action":["s3:GetObject","S3:putObject"],
                    "Resource":["arn:aws:s3:::data/project/*","arn:aws:s3:::data/readme"]
                },
                {
                    "Effect":"Deny",
                    "Action":"s3:GetObject",
                    "Resource":"arn:aws:s3:::data/project/private/*"
                }
            ]"#,
        ))?;
        assert!(policy.allows(Action::GetObject, "data", "project/report"));
        assert!(policy.allows(Action::GetObject, "data", "readme"));
        assert!(policy.allows(Action::PutObject, "data", "project/private/report"));
        assert!(!policy.allows(Action::GetObject, "data", "project/private/report"));
        assert!(!policy.allows(Action::GetObject, "data", "project-neighbor/report"));
        assert!(!policy.allows(Action::GetObject, "elsewhere", "project/report"));
        assert!(!policy.allows(Action::GetObject, "data", "readme-more"));
        assert!(!policy.allows(Action::DeleteObject, "data", "project/report"));
        assert!(!policy.allows(Action::ListBucket, "data", "project/"));
        Ok(())
    }

    #[test]
    fn list_permissions_constrain_request_prefix_and_hide_denied_subtrees(
    ) -> Result<(), &'static str> {
        let policy = Policy::parse(&document(
            r#"[
                {
                    "Effect":"Allow",
                    "Action":"s3:ListBucket",
                    "Resource":"arn:aws:s3:::data",
                    "Condition":{"StringLike":{"s3:prefix":["project/*","shared*"]}}
                },
                {
                    "Effect":"Deny",
                    "Action":"s3:ListBucket",
                    "Resource":"arn:aws:s3:::data",
                    "Condition":{"StringEquals":{"s3:prefix":"project/private/"}}
                }
            ]"#,
        ))?;
        assert!(policy.allows(Action::ListBucket, "data", "project/public/"));
        assert!(policy.allows(Action::ListBucket, "data", "shared"));
        assert!(!policy.allows(Action::ListBucket, "data", ""));
        assert!(!policy.allows(Action::ListBucket, "data", "pro"));
        assert!(!policy.allows(Action::ListBucket, "data", "project/"));
        assert!(!policy.allows(Action::ListBucket, "data", "project/private/child/"));
        assert!(!policy.allows(Action::ListBucket, "elsewhere", "project/public/"));
        Ok(())
    }

    #[test]
    fn list_string_equals_accepts_only_the_named_prefix() -> Result<(), &'static str> {
        let policy = Policy::parse(&document(
            r#"{
                "Effect":"Allow",
                "Action":"s3:ListBucket",
                "Resource":"arn:aws:s3:::data",
                "Condition":{"StringEquals":{"s3:prefix":"项目/"}}
            }"#,
        ))?;
        assert!(policy.allows(Action::ListBucket, "data", "项目/"));
        assert!(!policy.allows(Action::ListBucket, "data", "项目/子目录/"));
        Ok(())
    }

    #[test]
    fn unsupported_and_ambiguous_documents_are_rejected() {
        let base = r#"{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::data"}"#;
        for statement in [
            base.replace("s3:ListBucket", "s3:*"),
            base.replace("s3:ListBucket", "s3:GetObject"),
            base.replace("arn:aws:s3:::data", "*"),
            base.replace("arn:aws:s3:::data", "arn:aws:s3:::data*/"),
            base.replace("arn:aws:s3:::data", "arn:aws-cn:s3:::data"),
            base.replace("\"Action\"", "\"NotAction\""),
            base.replace("\"Resource\"", "\"NotResource\""),
            base.replace(r#""Effect":"Allow""#, r#""Effect":"Allow","Effect":"Deny""#),
            base.replacen('{', r#"{"Principal":"*","#, 1),
            base.replacen('{', r#"{"Condition":null,"#, 1),
            base.replacen('{', r#"{"Condition":{},"#, 1),
            base.replacen('{', r#"{"Condition":{"StringNotLike":{"s3:prefix":"private/*"}},"#, 1),
            base.replacen('{', r#"{"Condition":{"StringEquals":{"s3:prefix":"foo*"}},"#, 1),
            base.replacen('{', r#"{"Condition":{"StringLike":{"s3:prefix":"foo*/bar"}},"#, 1),
            base.replacen('{', r#"{"Condition":{"StringLike":{"s3:prefix":"foo??"}},"#, 1),
            base.replacen('{', r#"{"Condition":{"StringLike":{"s3:prefix":"${aws:username}/*"}},"#, 1),
            base.replacen('{', r#"{"Condition":{"StringLike":{"s3:prefix":[]}},"#, 1),
            base.replacen('{', r#"{"Condition":{"StringLike":{"s3:prefix":"a","s3:prefix":"b"}},"#, 1),
            base.replacen(
                '{',
                r#"{"Condition":{"StringLike":{"s3:prefix":"a"},"StringEquals":{"s3:prefix":"b"}},"#,
                1,
            ),
            "[]".to_owned(),
        ] {
            assert!(Policy::parse(&document(&statement)).is_err(), "{statement}");
        }
        assert!(Policy::parse(&document(base).replace("2012-10-17", "2008-10-17")).is_err());
        assert!(Policy::parse(&document(base).replace(
            "\"Version\":\"2012-10-17\"",
            "\"Version\":\"2012-10-17\",\"Version\":\"2012-10-17\""
        ))
        .is_err());
    }
}
