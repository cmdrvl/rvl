use crate::format::ident_human::render_identifier_human;
use crate::format::ident_json::encode_identifier_json;

/// Internal discriminator for key components that came from a string-valued cell.
/// It is removed by every display function below, so it never changes the public
/// key/refusal representation.
pub(crate) const STRING_KEY_TAG: &[u8] = b"\0rvl-string:";

pub(crate) fn string_key_component(component: &[u8]) -> Vec<u8> {
    let mut tagged = Vec::with_capacity(STRING_KEY_TAG.len() + component.len());
    tagged.extend_from_slice(STRING_KEY_TAG);
    tagged.extend_from_slice(component);
    tagged
}

pub(crate) fn display_key_component(component: &[u8]) -> &[u8] {
    component.strip_prefix(STRING_KEY_TAG).unwrap_or(component)
}

/// Render a key tuple for human-facing labels. The label is display-only;
/// machine consumers use the structured component array in JSON.
pub fn render_key_human(components: &[Vec<u8>]) -> String {
    components
        .iter()
        .map(|component| render_identifier_human(display_key_component(component)))
        .collect::<Vec<_>>()
        .join(" + ")
}

/// Render the backward-compatible JSON label for a key tuple.
pub fn encode_key_label_json(components: &[Vec<u8>]) -> String {
    encode_key_components_json(components).join(" + ")
}

/// Encode each tuple component independently so composite keys remain
/// machine-readable and unambiguous.
pub fn encode_key_components_json(components: &[Vec<u8>]) -> Vec<String> {
    components
        .iter()
        .map(|component| encode_identifier_json(display_key_component(component)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_composite_keys_component_by_component() {
        let key = vec![b"A".to_vec(), vec![0xff]];
        assert_eq!(render_key_human(&key), "A + hex:ff");
        assert_eq!(encode_key_label_json(&key), "u8:A + hex:ff");
        assert_eq!(
            encode_key_components_json(&key),
            vec!["u8:A".to_string(), "hex:ff".to_string()]
        );
    }
}
