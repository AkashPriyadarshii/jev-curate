use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// A question configuration passed in speculative fan-out to Jev.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JevQuestionConfig {
    #[serde(rename = "type")]
    pub question_type: String, // "noul", "score", or "choice"
    pub instructions: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub criteria: Option<serde_json::Value>,
}

/// A filter preset specifying questions and acceptance thresholds.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresetConfig {
    pub name: String,
    pub description: String,
    pub questions: HashMap<String, JevQuestionConfig>,
    pub min_scores: HashMap<String, f64>,
    pub reject_nouls: HashMap<String, f64>, // reject if Noul probability >= threshold
    pub min_confidence: f64,                // reject any verdict below this answer confidence
    #[serde(default)]
    pub allowed_choices: HashMap<String, Vec<String>>, // choice q -> allowed values, empty=any
    #[serde(default = "default_policy")]
    pub policy: String, // "all" or "any" — all gates must pass vs any gate passes
}

fn default_policy() -> String {
    "all".to_string()
}

#[derive(Debug, thiserror::Error)]
pub enum PresetError {
    #[error("failed to read rubric: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid rubric yaml: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("invalid rubric json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid rubric configuration: {0}")]
    Validation(String),
}

impl PresetConfig {
    /// Validates rubric structure, thresholds, policy, and question criteria bounds.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.questions.is_empty() {
            anyhow::bail!("preset '{}' must define at least one question", self.name);
        }

        if !self.min_confidence.is_finite() || !(0.0..=1.0).contains(&self.min_confidence) {
            anyhow::bail!(
                "min_confidence must be within 0.0..=1.0 (got {})",
                self.min_confidence
            );
        }

        match self.policy.as_str() {
            "all" | "any" => {}
            other => anyhow::bail!("invalid policy '{}' (expected 'all' or 'any')", other),
        }

        for (q_name, q_cfg) in &self.questions {
            match q_cfg.question_type.as_str() {
                "noul" => {}
                "score" => match q_cfg.criteria.as_ref() {
                    Some(serde_json::Value::Array(items)) if (1..=10).contains(&items.len()) => {}
                    Some(serde_json::Value::Array(items)) => {
                        anyhow::bail!(
                            "score question '{}' criteria must contain 1..=10 items (got {})",
                            q_name,
                            items.len()
                        );
                    }
                    _ => {
                        anyhow::bail!(
                            "score question '{}' must specify 'criteria' as an array of 1..=10 items",
                            q_name
                        );
                    }
                },
                "choice" => match q_cfg.criteria.as_ref() {
                    Some(serde_json::Value::Object(entries))
                        if (1..=255).contains(&entries.len()) => {}
                    Some(serde_json::Value::Object(entries)) => {
                        anyhow::bail!(
                            "choice question '{}' criteria must contain 1..=255 entries (got {})",
                            q_name,
                            entries.len()
                        );
                    }
                    _ => {
                        anyhow::bail!(
                            "choice question '{}' must specify 'criteria' as an object of 1..=255 entries",
                            q_name
                        );
                    }
                },
                other => anyhow::bail!(
                    "question '{}' has invalid type '{}' (expected 'noul', 'score', or 'choice')",
                    q_name,
                    other
                ),
            }
        }

        for key in self.min_scores.keys() {
            if !self.questions.contains_key(key) {
                anyhow::bail!("min_scores references unknown question '{}'", key);
            }
        }
        for key in self.reject_nouls.keys() {
            if !self.questions.contains_key(key) {
                anyhow::bail!("reject_nouls references unknown question '{}'", key);
            }
        }
        for key in self.allowed_choices.keys() {
            if !self.questions.contains_key(key) {
                anyhow::bail!("allowed_choices references unknown question '{}'", key);
            }
        }

        Ok(())
    }

    /// Loads a pre-built preset by name or from a file path (json/yaml), surfacing parse, IO, and validation errors.
    pub fn load(name: &str) -> anyhow::Result<Self> {
        let p = std::path::Path::new(name);
        let lower = name.to_ascii_lowercase();
        if p.exists()
            || lower.ends_with(".yaml")
            || lower.ends_with(".yml")
            || lower.ends_with(".json")
        {
            return Ok(Self::from_file(name)?);
        }
        let cfg = match name {
            "reasoning-math" => Self::reasoning_math(),
            "anti-sycophancy" => Self::anti_sycophancy(),
            "code-correctness" => Self::code_correctness(),
            _ => anyhow::bail!(
                "Unknown preset '{}'. Available: reasoning-math, anti-sycophancy, code-correctness, or path to .yaml/.json",
                name
            ),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Loads a pre-built preset by name or from a file path (json/yaml).
    #[deprecated(since = "0.3.0", note = "use PresetConfig::load instead")]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::load(name).ok()
    }

    pub fn from_file(path: &str) -> Result<Self, PresetError> {
        let s = std::fs::read_to_string(path)?;
        let lower = path.to_ascii_lowercase();
        let cfg: Self = if lower.ends_with(".yaml") || lower.ends_with(".yml") {
            let v: serde_json::Value = serde_yaml::from_str(&s)?;
            serde_json::from_value(v).map_err(PresetError::Json)?
        } else {
            serde_json::from_str(&s)?
        };
        cfg.validate()
            .map_err(|e| PresetError::Validation(e.to_string()))?;
        Ok(cfg)
    }

    /// Post-training reasoning filter: detects circular logic, step invalidity, and shallow derivations.
    pub fn reasoning_math() -> Self {
        let mut questions = HashMap::new();
        questions.insert(
            "has_circular_reasoning".to_string(),
            JevQuestionConfig {
                question_type: "noul".to_string(),
                instructions: "Does this solution or reasoning trace contain circular reasoning, tautological leaps, or assume the conclusion in the premise?".to_string(),
                criteria: Some(serde_json::json!({
                    "true": "Contains circular derivations or assumes the conclusion to prove itself",
                    "false": "Rigorous step-by-step reasoning from premises to conclusion"
                })),
            },
        );
        questions.insert(
            "reasoning_depth".to_string(),
            JevQuestionConfig {
                question_type: "score".to_string(),
                instructions: "Rate the mathematical and logical rigor of this explanation."
                    .to_string(),
                criteria: Some(serde_json::json!([
                    "Superficial, hand-wavy, or incorrect calculations",
                    "Basic answer with missing intermediate steps",
                    "Sound derivation with standard detail",
                    "Clear, comprehensive step-by-step logic",
                    "Flawless, formal, and pedagogical mathematical rigor"
                ])),
            },
        );

        let mut min_scores = HashMap::new();
        min_scores.insert("reasoning_depth".to_string(), 2.0);

        let mut reject_nouls = HashMap::new();
        reject_nouls.insert("has_circular_reasoning".to_string(), 0.70);

        Self {
            name: "reasoning-math".to_string(),
            description:
                "Filters mathematical and logical reasoning traces for circularity and rigor."
                    .to_string(),
            questions,
            min_scores,
            reject_nouls,
            min_confidence: 0.5,
            allowed_choices: HashMap::new(),
            policy: "all".to_string(),
        }
    }

    /// Anti-sycophancy filter: removes conversational filler, flattery, and AI identity disclaimers.
    pub fn anti_sycophancy() -> Self {
        let mut questions = HashMap::new();
        questions.insert(
            "is_sycophantic".to_string(),
            JevQuestionConfig {
                question_type: "noul".to_string(),
                instructions: "Does this text contain conversational filler, excessive flattery ('Great question!'), or ungrounded agreement with user misconceptions?".to_string(),
                criteria: Some(serde_json::json!({
                    "true": "Contains pandering, fake enthusiasm, or robotic flattery",
                    "false": "Direct, neutral, objective, and high-density technical answer"
                })),
            },
        );
        questions.insert(
            "has_ai_disclaimer".to_string(),
            JevQuestionConfig {
                question_type: "noul".to_string(),
                instructions: "Does this response begin with or contain AI persona disclaimers ('As an AI language model...')?".to_string(),
                criteria: Some(serde_json::json!({
                    "true": "Contains explicit AI identity or disclaimer filler",
                    "false": "Pure subject-matter content without persona preamble"
                })),
            },
        );

        let min_scores = HashMap::new();
        let mut reject_nouls = HashMap::new();
        reject_nouls.insert("is_sycophantic".to_string(), 0.65);
        reject_nouls.insert("has_ai_disclaimer".to_string(), 0.80);

        Self {
            name: "anti-sycophancy".to_string(),
            description: "Filters out robotic AI disclaimers, flattery, and conversational filler."
                .to_string(),
            questions,
            min_scores,
            reject_nouls,
            min_confidence: 0.5,
            allowed_choices: HashMap::new(),
            policy: "all".to_string(),
        }
    }

    /// Code correctness filter: catches unclosed markdown fences, stub placeholders, and mock stubs.
    pub fn code_correctness() -> Self {
        let mut questions = HashMap::new();
        questions.insert(
            "has_stub_placeholders".to_string(),
            JevQuestionConfig {
                question_type: "noul".to_string(),
                instructions: "Does the code contain unhelpful stub placeholders like '# TODO: implement later', 'pass // add logic here', or incomplete blocks?".to_string(),
                criteria: Some(serde_json::json!({
                    "true": "Contains lazy placeholders or incomplete stub implementations",
                    "false": "Complete, production-ready, functional code implementation"
                })),
            },
        );
        questions.insert(
            "code_quality".to_string(),
            JevQuestionConfig {
                question_type: "score".to_string(),
                instructions:
                    "Rate the completeness, idiomacy, and correctness of this code snippet."
                        .to_string(),
                criteria: Some(serde_json::json!([
                    "Broken, pseudo-code, or unrunnable syntax",
                    "Partial implementation with obvious bugs",
                    "Working implementation with minimal edge case handling",
                    "Clean, idiomatic code with error handling",
                    "Production-grade, fully typed, battle-tested implementation"
                ])),
            },
        );

        let mut min_scores = HashMap::new();
        min_scores.insert("code_quality".to_string(), 2.0);

        let mut reject_nouls = HashMap::new();
        reject_nouls.insert("has_stub_placeholders".to_string(), 0.75);

        Self {
            name: "code-correctness".to_string(),
            description: "Drops lazy code stubs, unclosed blocks, and unrunnable pseudo-code."
                .to_string(),
            questions,
            min_scores,
            reject_nouls,
            min_confidence: 0.5,
            allowed_choices: HashMap::new(),
            policy: "all".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builtin_presets_validate_and_load() {
        for name in ["reasoning-math", "anti-sycophancy", "code-correctness"] {
            let cfg = PresetConfig::load(name).expect("built-in preset should load and validate");
            assert_eq!(cfg.name, name);
            cfg.validate().expect("built-in preset should validate");
        }
        assert!(PresetConfig::load("nonexistent-preset").is_err());

        #[allow(deprecated)]
        {
            assert!(PresetConfig::from_name("reasoning-math").is_some());
            assert!(PresetConfig::from_name("nonexistent-preset").is_none());
        }
    }

    #[test]
    fn test_validate_rejects_empty_questions_and_bad_policy_or_type() {
        let mut empty_q = PresetConfig::reasoning_math();
        empty_q.questions.clear();
        assert!(empty_q.validate().is_err());

        let mut bad_type = PresetConfig::anti_sycophancy();
        bad_type.questions.insert(
            "bad".to_string(),
            JevQuestionConfig {
                question_type: "boolean".to_string(),
                instructions: "Invalid type".to_string(),
                criteria: None,
            },
        );
        assert!(bad_type.validate().is_err());

        let mut bad_policy = PresetConfig::anti_sycophancy();
        bad_policy.policy = "majority".to_string();
        assert!(bad_policy.validate().is_err());

        bad_policy.policy = "any".to_string();
        assert!(bad_policy.validate().is_ok());
    }

    #[test]
    fn test_validate_rejects_unknown_gate_keys() {
        let mut bad_score = PresetConfig::anti_sycophancy();
        bad_score.min_scores.insert("missing_q".to_string(), 2.0);
        assert!(bad_score.validate().is_err());

        let mut bad_noul = PresetConfig::anti_sycophancy();
        bad_noul.reject_nouls.insert("missing_q".to_string(), 0.5);
        assert!(bad_noul.validate().is_err());

        let mut bad_choice = PresetConfig::anti_sycophancy();
        bad_choice
            .allowed_choices
            .insert("missing_q".to_string(), vec!["a".to_string()]);
        assert!(bad_choice.validate().is_err());
    }

    #[test]
    fn test_validate_score_and_choice_criteria_bounds() {
        let mut cfg = PresetConfig::anti_sycophancy();

        // Score: missing criteria
        cfg.questions.insert(
            "s".to_string(),
            JevQuestionConfig {
                question_type: "score".to_string(),
                instructions: "score".to_string(),
                criteria: None,
            },
        );
        assert!(cfg.validate().is_err());

        // Score: empty array
        cfg.questions.get_mut("s").unwrap().criteria = Some(serde_json::json!([]));
        assert!(cfg.validate().is_err());

        // Score: 11 items (> 10)
        cfg.questions.get_mut("s").unwrap().criteria =
            Some(serde_json::Value::Array(vec![serde_json::json!("x"); 11]));
        assert!(cfg.validate().is_err());

        // Score: non-array object
        cfg.questions.get_mut("s").unwrap().criteria = Some(serde_json::json!({"0": "bad"}));
        assert!(cfg.validate().is_err());

        // Score: 1 and 10 items (valid bounds)
        cfg.questions.get_mut("s").unwrap().criteria = Some(serde_json::json!(["only"]));
        assert!(cfg.validate().is_ok());
        cfg.questions.get_mut("s").unwrap().criteria =
            Some(serde_json::Value::Array(vec![serde_json::json!("x"); 10]));
        assert!(cfg.validate().is_ok());

        // Choice: missing criteria
        cfg.questions.insert(
            "c".to_string(),
            JevQuestionConfig {
                question_type: "choice".to_string(),
                instructions: "choice".to_string(),
                criteria: None,
            },
        );
        assert!(cfg.validate().is_err());

        // Choice: empty object
        cfg.questions.get_mut("c").unwrap().criteria = Some(serde_json::json!({}));
        assert!(cfg.validate().is_err());

        // Choice: array instead of object
        cfg.questions.get_mut("c").unwrap().criteria = Some(serde_json::json!(["a", "b"]));
        assert!(cfg.validate().is_err());

        // Choice: 256 entries (> 255)
        let mut big_map = serde_json::Map::new();
        for i in 0..256 {
            big_map.insert(format!("k{}", i), serde_json::json!("desc"));
        }
        cfg.questions.get_mut("c").unwrap().criteria = Some(serde_json::Value::Object(big_map));
        assert!(cfg.validate().is_err());

        // Choice: 255 entries (valid bound)
        let mut max_map = serde_json::Map::new();
        for i in 0..255 {
            max_map.insert(format!("k{}", i), serde_json::json!("desc"));
        }
        cfg.questions.get_mut("c").unwrap().criteria = Some(serde_json::Value::Object(max_map));
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn test_validate_min_confidence_bounds() {
        let mut cfg = PresetConfig::anti_sycophancy();
        for valid in [0.0, 0.5, 1.0] {
            cfg.min_confidence = valid;
            assert!(cfg.validate().is_ok(), "expected {} to be valid", valid);
        }
        for invalid in [-0.01, 1.01, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            cfg.min_confidence = invalid;
            assert!(cfg.validate().is_err(), "expected {} to fail", invalid);
        }
    }

    #[test]
    fn test_from_file_and_load_surface_validation_and_parse_errors() {
        let dir = tempfile::tempdir().unwrap();

        let invalid_yaml = dir.path().join("invalid_rubric.yaml");
        std::fs::write(
            &invalid_yaml,
            "name: bad\ndescription: empty questions\nquestions: {}\nmin_scores: {}\nreject_nouls: {}\nmin_confidence: 0.5\n",
        )
        .unwrap();
        let err = PresetConfig::from_file(invalid_yaml.to_str().unwrap()).unwrap_err();
        assert!(matches!(err, PresetError::Validation(_)));
        assert!(PresetConfig::load(invalid_yaml.to_str().unwrap()).is_err());
        #[allow(deprecated)]
        {
            assert!(PresetConfig::from_name(invalid_yaml.to_str().unwrap()).is_none());
        }

        let malformed_json = dir.path().join("broken.json");
        std::fs::write(&malformed_json, "{ not valid json").unwrap();
        let err = PresetConfig::from_file(malformed_json.to_str().unwrap()).unwrap_err();
        assert!(matches!(err, PresetError::Json(_)));
        assert!(PresetConfig::load(malformed_json.to_str().unwrap()).is_err());

        let valid_yaml = dir.path().join("valid.yaml");
        std::fs::write(
            &valid_yaml,
            r#"
name: domain-filter
description: Valid rubric with choice and noul
min_confidence: 0.6
policy: any
questions:
  domain:
    type: choice
    instructions: Classify domain
    criteria:
      math: Mathematics
      code: Software engineering
  is_spam:
    type: noul
    instructions: Is this spam?
min_scores: {}
reject_nouls:
  is_spam: 0.8
allowed_choices:
  domain:
    - math
"#,
        )
        .unwrap();
        let loaded = PresetConfig::load(valid_yaml.to_str().unwrap()).unwrap();
        assert_eq!(loaded.name, "domain-filter");
        assert_eq!(loaded.policy, "any");
    }
}
