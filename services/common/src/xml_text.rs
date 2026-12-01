//! Text that quick-xml hands over in pieces.
//!
//! Since quick-xml 0.38 an entity or character reference in text (`&amp;`,
//! `&#38;`) is its own event (`Event::GeneralRef`), between the text events
//! on either side, instead of being unescaped inside one text event. A
//! reader that keeps the text of an element resolves each reference here and
//! appends it where it stood.

use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::BytesRef;

/// The text a reference stands for: a character reference (`&#38;`,
/// `&#x26;`) or one of XML's five predefined entities. `None` for any other
/// entity (a DTD's own, which these readers never load), which is dropped.
pub fn reference(r: &BytesRef) -> Option<String> {
    if let Ok(Some(c)) = r.resolve_char_ref() {
        return Some(c.to_string());
    }
    let name = r.decode().ok()?;
    resolve_predefined_entity(&name).map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use quick_xml::events::Event;
    use quick_xml::Reader;

    fn text(xml: &str) -> String {
        let mut reader = Reader::from_str(xml);
        let mut out = String::new();
        loop {
            match reader.read_event().unwrap() {
                Event::Text(t) => out.push_str(&t.decode().unwrap()),
                Event::GeneralRef(r) => out.push_str(&reference(&r).unwrap_or_default()),
                Event::Eof => break,
                _ => {}
            }
        }
        out
    }

    #[test]
    fn predefined_and_character_references_are_resolved_in_place() {
        assert_eq!(
            text("<t>5 days &amp; more &lt;now&gt; &#38; &#x26; &quot;x&quot; &apos;y&apos;</t>"),
            "5 days & more <now> & & \"x\" 'y'"
        );
    }

    #[test]
    fn an_unknown_entity_is_dropped() {
        assert_eq!(text("<t>a&nbsp;b</t>"), "ab");
    }
}
