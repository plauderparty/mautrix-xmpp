package xmppwire

import "strings"

// NSMUCOwner is the XEP-0045 room configuration/owner namespace.
const NSMUCOwner = "http://jabber.org/protocol/muc#owner"

// DataField is one XEP-0004 jabber:x:data field. Options and labels are
// deliberately not needed for submission; existing values and types are kept
// so server-required fields continue to validate.
type DataField struct {
	Var    string
	Type   string
	Values []string
}

// DataForm is the subset of XEP-0004 forms needed for MUC configuration.
type DataForm struct {
	Type   string
	Fields []DataField
}

// Field returns the existing field with variable, or nil when the form did
// not offer it. Callers must not invent server fields.
func (f *DataForm) Field(variable string) *DataField {
	if f == nil {
		return nil
	}
	for i := range f.Fields {
		if f.Fields[i].Var == variable {
			return &f.Fields[i]
		}
	}
	return nil
}

// Set replaces the values of an existing XEP-0004 field.
func (f *DataForm) Set(variable string, values ...string) {
	field := f.Field(variable)
	if field == nil {
		// Never add a server field that was not offered by its form.
		return
	}
	field.Values = append([]string(nil), values...)
}

// Value returns the first value of field variable, or the empty string.
func (f *DataForm) Value(variable string) string {
	field := f.Field(variable)
	if field == nil || len(field.Values) == 0 {
		return ""
	}
	return field.Values[0]
}

// ParseDataForm parses a bounded jabber:x:data form element. Fields are
// flattened in document order; nested submit/cancel semantics stay with the
// caller because XEP-0045 room configuration uses submit forms.
func ParseDataForm(x *Element) *DataForm {
	if x == nil || x.Name.Space != NSDataForm || x.Name.Local != "x" {
		return nil
	}
	form := &DataForm{Type: strings.ToLower(x.Attr("type"))}
	for _, field := range x.ChildrenNamed(NSDataForm, "field") {
		out := DataField{Var: field.Attr("var"), Type: strings.ToLower(field.Attr("type"))}
		for _, value := range field.ChildrenNamed(NSDataForm, "value") {
			out.Values = append(out.Values, value.Text)
		}
		if out.Var != "" {
			form.Fields = append(form.Fields, out)
		}
	}
	return form
}

// BuildMUCOwnerGet requests the XEP-0045 room configuration form.
func BuildMUCOwnerGet(room, id string) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "get").SetAttr("id", id).SetAttr("to", room)
	iq.Add(New(NSMUCOwner, "query"))
	return iq
}

// BuildMUCOwnerSubmit submits an XEP-0045 room configuration form using only
// the supplied field definitions.
func BuildMUCOwnerSubmit(room, id string, form *DataForm) *Element {
	iq := New(NSClient, "iq").SetAttr("type", "set").SetAttr("id", id).SetAttr("to", room)
	query := New(NSMUCOwner, "query")
	x := New(NSDataForm, "x").SetAttr("type", "submit")
	for _, field := range form.Fields {
		el := New(NSDataForm, "field").SetAttr("var", field.Var)
		if field.Type != "" {
			el.SetAttr("type", field.Type)
		}
		for _, value := range field.Values {
			el.Add(WithText(NSDataForm, "value", value))
		}
		x.Add(el)
	}
	query.Add(x)
	iq.Add(query)
	return iq
}
