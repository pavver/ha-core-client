use serde::Serialize;

/// Entities, devices, areas, floors, or labels excluded from a [`Target`]
/// (Home Assistant 2026.11+). Serializes to Home Assistant's `target.exclude` object;
/// empty lists are omitted, and nested exclusions are disallowed by the type.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct TargetExclude {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub entity_id: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub device_id: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub area_id: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub floor_id: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub label_id: Vec<String>,
}

impl TargetExclude {
    /// An empty exclusion set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Excludes one entity.
    pub fn entity(id: impl Into<String>) -> Self {
        Self::new().and_entity(id)
    }

    /// Excludes several entities.
    pub fn entities<I, S>(ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self { entity_id: ids.into_iter().map(Into::into).collect(), ..Self::default() }
    }

    /// Excludes one device.
    pub fn device(id: impl Into<String>) -> Self {
        Self::new().and_device(id)
    }

    /// Excludes one area.
    pub fn area(id: impl Into<String>) -> Self {
        Self::new().and_area(id)
    }

    /// Excludes one floor.
    pub fn floor(id: impl Into<String>) -> Self {
        Self::new().and_floor(id)
    }

    /// Excludes one label.
    pub fn label(id: impl Into<String>) -> Self {
        Self::new().and_label(id)
    }

    /// Adds an excluded entity.
    pub fn and_entity(mut self, id: impl Into<String>) -> Self {
        self.entity_id.push(id.into());
        self
    }

    /// Adds an excluded device.
    pub fn and_device(mut self, id: impl Into<String>) -> Self {
        self.device_id.push(id.into());
        self
    }

    /// Adds an excluded area.
    pub fn and_area(mut self, id: impl Into<String>) -> Self {
        self.area_id.push(id.into());
        self
    }

    /// Adds an excluded floor.
    pub fn and_floor(mut self, id: impl Into<String>) -> Self {
        self.floor_id.push(id.into());
        self
    }

    /// Adds an excluded label.
    pub fn and_label(mut self, id: impl Into<String>) -> Self {
        self.label_id.push(id.into());
        self
    }

    /// `true` if nothing is excluded.
    pub fn is_empty(&self) -> bool {
        self.entity_id.is_empty()
            && self.device_id.is_empty()
            && self.area_id.is_empty()
            && self.floor_id.is_empty()
            && self.label_id.is_empty()
    }

    fn extend(&mut self, other: Self) {
        self.entity_id.extend(other.entity_id);
        self.device_id.extend(other.device_id);
        self.area_id.extend(other.area_id);
        self.floor_id.extend(other.floor_id);
        self.label_id.extend(other.label_id);
    }
}

/// What a service call acts on. Serializes to Home Assistant's `target` object; empty lists are omitted.
///
/// Anything that converts into a `Target` can be passed to
/// [`HAClient::call_service`](crate::HAClient::call_service): `()` (no target), a single
/// entity id (`"light.kitchen"`), or a list of entity ids. Use the constructors for other kinds.
///
/// ```
/// use ha_core_client::Target;
/// let target = Target::area("kitchen").and_entity("light.porch");
/// assert!(!target.is_empty());
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Target {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub entity_id: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub device_id: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub area_id: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub floor_id: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub label_id: Vec<String>,
    /// Entities, devices, areas, floors, or labels excluded from this target
    /// (Home Assistant 2026.11+). Omitted from JSON when empty.
    #[serde(skip_serializing_if = "TargetExclude::is_empty")]
    pub exclude: TargetExclude,
}

impl Target {
    /// An empty target (the service acts on its own data only).
    pub fn new() -> Self {
        Self::default()
    }

    /// Targets one entity.
    pub fn entity(id: impl Into<String>) -> Self {
        Self::new().and_entity(id)
    }

    /// Targets several entities.
    pub fn entities<I, S>(ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self { entity_id: ids.into_iter().map(Into::into).collect(), ..Self::default() }
    }

    /// Targets one device.
    pub fn device(id: impl Into<String>) -> Self {
        Self::new().and_device(id)
    }

    /// Targets one area.
    pub fn area(id: impl Into<String>) -> Self {
        Self::new().and_area(id)
    }

    /// Targets one floor.
    pub fn floor(id: impl Into<String>) -> Self {
        Self::new().and_floor(id)
    }

    /// Targets one label.
    pub fn label(id: impl Into<String>) -> Self {
        Self::new().and_label(id)
    }

    /// Adds an entity.
    pub fn and_entity(mut self, id: impl Into<String>) -> Self {
        self.entity_id.push(id.into());
        self
    }

    /// Adds a device.
    pub fn and_device(mut self, id: impl Into<String>) -> Self {
        self.device_id.push(id.into());
        self
    }

    /// Adds an area.
    pub fn and_area(mut self, id: impl Into<String>) -> Self {
        self.area_id.push(id.into());
        self
    }

    /// Adds a floor.
    pub fn and_floor(mut self, id: impl Into<String>) -> Self {
        self.floor_id.push(id.into());
        self
    }

    /// Adds a label.
    pub fn and_label(mut self, id: impl Into<String>) -> Self {
        self.label_id.push(id.into());
        self
    }

    /// Merges exclusions into this target (Home Assistant 2026.11+).
    pub fn exclude(mut self, exclude: TargetExclude) -> Self {
        self.exclude.extend(exclude);
        self
    }

    /// Excludes an entity from this target (Home Assistant 2026.11+).
    pub fn exclude_entity(mut self, id: impl Into<String>) -> Self {
        self.exclude.entity_id.push(id.into());
        self
    }

    /// Excludes a device from this target (Home Assistant 2026.11+).
    pub fn exclude_device(mut self, id: impl Into<String>) -> Self {
        self.exclude.device_id.push(id.into());
        self
    }

    /// Excludes an area from this target (Home Assistant 2026.11+).
    pub fn exclude_area(mut self, id: impl Into<String>) -> Self {
        self.exclude.area_id.push(id.into());
        self
    }

    /// Excludes a floor from this target (Home Assistant 2026.11+).
    pub fn exclude_floor(mut self, id: impl Into<String>) -> Self {
        self.exclude.floor_id.push(id.into());
        self
    }

    /// Excludes a label from this target (Home Assistant 2026.11+).
    pub fn exclude_label(mut self, id: impl Into<String>) -> Self {
        self.exclude.label_id.push(id.into());
        self
    }

    /// `true` if nothing is targeted.
    pub fn is_empty(&self) -> bool {
        self.entity_id.is_empty()
            && self.device_id.is_empty()
            && self.area_id.is_empty()
            && self.floor_id.is_empty()
            && self.label_id.is_empty()
    }
}

impl From<()> for Target {
    fn from(_: ()) -> Self {
        Self::new()
    }
}

impl From<&str> for Target {
    fn from(id: &str) -> Self {
        Self::entity(id)
    }
}

impl From<String> for Target {
    fn from(id: String) -> Self {
        Self::entity(id)
    }
}

impl From<&String> for Target {
    fn from(id: &String) -> Self {
        Self::entity(id.as_str())
    }
}

impl<const N: usize> From<[&str; N]> for Target {
    fn from(ids: [&str; N]) -> Self {
        Self::entities(ids)
    }
}

impl From<Vec<String>> for Target {
    fn from(ids: Vec<String>) -> Self {
        Self::entities(ids)
    }
}

impl From<Vec<&str>> for Target {
    fn from(ids: Vec<&str>) -> Self {
        Self::entities(ids)
    }
}

impl From<&[&str]> for Target {
    fn from(ids: &[&str]) -> Self {
        Self::entities(ids.iter().copied())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, to_value};

    #[test]
    fn empty_serializes_to_empty_object() {
        assert_eq!(to_value(Target::new()).unwrap(), json!({}));
        assert!(Target::new().is_empty());
    }

    #[test]
    fn constructors() {
        assert_eq!(to_value(Target::entity("light.a")).unwrap(), json!({"entity_id": ["light.a"]}));
        assert_eq!(to_value(Target::entities(["a.x", "a.y"])).unwrap(), json!({"entity_id": ["a.x", "a.y"]}));
        assert_eq!(to_value(Target::device("d1")).unwrap(), json!({"device_id": ["d1"]}));
        assert_eq!(to_value(Target::area("kitchen")).unwrap(), json!({"area_id": ["kitchen"]}));
        assert_eq!(to_value(Target::floor("f")).unwrap(), json!({"floor_id": ["f"]}));
        assert_eq!(to_value(Target::label("l")).unwrap(), json!({"label_id": ["l"]}));
    }

    #[test]
    fn builders_combine() {
        let t = Target::area("kitchen").and_entity("light.a").and_entity("light.b").and_device("d").and_floor("f").and_label("l");
        assert!(!t.is_empty());
        assert_eq!(
            to_value(t).unwrap(),
            json!({"entity_id": ["light.a", "light.b"], "device_id": ["d"], "area_id": ["kitchen"],
                   "floor_id": ["f"], "label_id": ["l"]})
        );
        assert_eq!(Target::entity("a.b").and_area("x"), Target::area("x").and_entity("a.b"));
    }

    #[test]
    fn conversions_are_entity_ids() {
        let one = Target::entity("light.a");
        let s = String::from("light.a");
        assert_eq!(Target::from("light.a"), one);
        assert_eq!(Target::from(s.clone()), one);
        assert_eq!(Target::from(&s), one);
        assert_eq!(Target::from(()), Target::new());
        let two = Target::entities(["light.a", "light.b"]);
        assert_eq!(Target::from(["light.a", "light.b"]), two);
        assert_eq!(Target::from(vec!["light.a", "light.b"]), two);
        assert_eq!(Target::from(vec!["light.a".to_string(), "light.b".to_string()]), two);
        let slice: &[&str] = &["light.a", "light.b"];
        assert_eq!(Target::from(slice), two);
    }

    #[test]
    fn target_exclude_wire_format() {
        let t = Target::floor("ground_floor")
            .exclude_area("kitchen")
            .exclude_label("night_light")
            .exclude(TargetExclude::entity("light.desk").and_device("d1").and_floor("f2"));
        assert!(!t.exclude.is_empty());
        assert_eq!(
            to_value(t).unwrap(),
            json!({
                "floor_id": ["ground_floor"],
                "exclude": {
                    "entity_id": ["light.desk"],
                    "device_id": ["d1"],
                    "area_id": ["kitchen"],
                    "floor_id": ["f2"],
                    "label_id": ["night_light"]
                }
            })
        );
        assert!(TargetExclude::new().is_empty());
        assert_eq!(
            to_value(TargetExclude::entities(["light.a", "light.b"])).unwrap(),
            json!({"entity_id": ["light.a", "light.b"]})
        );
    }
}
