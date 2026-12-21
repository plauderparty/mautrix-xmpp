package xmppwire

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
)

// EncodeXML serializes a constructed element tree to UTF-8 XML. The output is
// used for decrypted SCE envelopes and diagnostics; it is not re-emitted from
// untrusted parsed trees without going through the typed builders above.
func EncodeXML(root *Element) ([]byte, error) {
	if root == nil {
		return nil, errors.New("nil XML element")
	}
	var buf bytes.Buffer
	enc := xml.NewEncoder(&buf)
	tokens := NewTokenReader(root)
	for {
		tok, err := tokens.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if err := enc.EncodeToken(tok); err != nil {
			return nil, err
		}
	}
	if err := enc.Flush(); err != nil {
		return nil, err
	}
	if buf.Len() > MaxElementSize {
		return nil, fmt.Errorf("%w: serialized element exceeds %d bytes", ErrTooLarge, MaxElementSize)
	}
	return buf.Bytes(), nil
}

// ParseXML parses exactly one complete XML element, applying the same depth and
// size limits as stanza parsing. Trailing data is rejected.
func ParseXML(data []byte) (*Element, error) {
	if len(data) == 0 {
		return nil, io.EOF
	}
	if len(data) > MaxElementSize {
		return nil, fmt.Errorf("%w: XML document size", ErrTooLarge)
	}
	dec := xml.NewDecoder(bytes.NewReader(data))
	dec.Strict = true
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			el, err := ParseElement(dec, t)
			if err != nil {
				return nil, err
			}
			// Only whitespace and XML comments/PIs may trail the root element.
			for {
				tail, err := dec.Token()
				if errors.Is(err, io.EOF) {
					return el, nil
				}
				if err != nil {
					return nil, err
				}
				switch tailToken := tail.(type) {
				case xml.CharData:
					if len(bytes.TrimSpace(tailToken)) != 0 {
						return nil, errors.New("trailing XML content")
					}
				case xml.Comment, xml.ProcInst:
				default:
					return nil, errors.New("trailing XML content")
				}
			}
		case xml.CharData:
			if len(bytes.TrimSpace(t)) != 0 {
				return nil, errors.New("text before XML root element")
			}
		case xml.ProcInst:
			if t.Target != "xml" {
				return nil, errors.New("unexpected processing instruction")
			}
		case xml.Comment:
		default:
			return nil, errors.New("unexpected XML token")
		}
	}
}
