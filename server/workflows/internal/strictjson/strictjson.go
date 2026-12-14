// Package strictjson decodes request JSON the way the published schemas read it.
//
// encoding/json matches an object key to a struct field without regard to case and
// keeps the last of two repeated keys. Then {"secret_headers":A,"SECRET_HEADERS":B}
// or two "allowed_secrets" keys decode to a value that differs from the JSON a
// person reviewed. Decode rejects both forms at every level before it decodes.
package strictjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
)

// Decode checks data with Check, then decodes exactly one JSON value into target
// and rejects unknown fields.
func Decode(data []byte, target any) error {
	if err := Check(data, reflect.TypeOf(target)); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return ErrTrailingData
	}
	return nil
}

// ErrTrailingData means the body holds more than one JSON value.
var ErrTrailingData = errors.New("request must contain one JSON value")

// Check walks one JSON value with the Go type it decodes into. No object may
// repeat a key, and a key for a struct field must equal the field's json name
// exactly. Fields without a json tag keep the case-insensitive match that
// encoding/json uses. Maps, interfaces and json.RawMessage get the repeat check only.
//
// Check reports nothing for data that is not valid JSON: json.Valid runs first and
// limits nesting depth, so the recursive walk cannot exhaust the stack. Callers
// decode the same data afterwards, and that decode reports the syntax error.
func Check(data []byte, t reflect.Type) error {
	if !json.Valid(data) {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var path []string
	return walk(decoder, t, &path)
}

// CheckAs is Check for the type T.
func CheckAs[T any](data []byte) error {
	return Check(data, reflect.TypeFor[T]())
}

func walk(decoder *json.Decoder, t reflect.Type, path *[]string) error {
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('['):
		var elem reflect.Type
		if t != nil && (t.Kind() == reflect.Slice || t.Kind() == reflect.Array) {
			elem = t.Elem()
		}
		*path = append(*path, "[]")
		for decoder.More() {
			if err := walk(decoder, elem, path); err != nil {
				return err
			}
		}
		*path = (*path)[:len(*path)-1]
	case json.Delim('{'):
		var named *structFields
		var elem reflect.Type
		if t != nil && t.Kind() == reflect.Struct {
			named = fieldsOf(t)
		} else if t != nil && t.Kind() == reflect.Map {
			elem = t.Elem()
		}
		seen := map[string]bool{}
		for decoder.More() {
			token, err := decoder.Token()
			if err != nil {
				return err
			}
			key, _ := token.(string)
			if seen[key] {
				return fmt.Errorf("%s: repeated key %q", where(*path), key)
			}
			seen[key] = true
			next := elem
			if named != nil {
				field, ok := named.lookup(key)
				if !ok && named.folds(key) {
					return fmt.Errorf("%s: unknown key %q (property names are case-sensitive)", where(*path), key)
				}
				if !ok {
					return fmt.Errorf("%s: unknown key %q", where(*path), key)
				}
				next = field
			}
			*path = append(*path, key)
			if err := walk(decoder, next, path); err != nil {
				return err
			}
			*path = (*path)[:len(*path)-1]
		}
	default:
		return nil
	}
	_, err = decoder.Token()
	return err
}

func where(path []string) string {
	if len(path) == 0 {
		return "top level"
	}
	return strings.ReplaceAll(strings.Join(path, "."), ".[]", "[]")
}

type structFields struct {
	exact map[string]reflect.Type
	loose []untagged
}

type untagged struct {
	name string
	t    reflect.Type
}

func (f *structFields) lookup(key string) (reflect.Type, bool) {
	if t, ok := f.exact[key]; ok {
		return t, true
	}
	for _, field := range f.loose {
		if strings.EqualFold(field.name, key) {
			return field.t, true
		}
	}
	return nil, false
}

func (f *structFields) folds(key string) bool {
	for name := range f.exact {
		if strings.EqualFold(name, key) {
			return true
		}
	}
	return false
}

var cache sync.Map

// fieldsOf lists the json names of t the way encoding/json does: a "-" tag hides a
// field, an untagged embedded struct promotes its fields, and an outer field hides a
// promoted field of the same name.
func fieldsOf(t reflect.Type) *structFields {
	if cached, ok := cache.Load(t); ok {
		return cached.(*structFields)
	}
	fields := &structFields{exact: map[string]reflect.Type{}}
	var promoted []*structFields
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		tag := field.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if field.Anonymous && name == "" {
			inner := field.Type
			if inner.Kind() == reflect.Pointer {
				inner = inner.Elem()
			}
			if inner.Kind() == reflect.Struct {
				promoted = append(promoted, fieldsOf(inner))
				continue
			}
		}
		if !field.IsExported() {
			continue
		}
		if name == "" {
			fields.loose = append(fields.loose, untagged{field.Name, field.Type})
			continue
		}
		fields.exact[name] = field.Type
	}
	for _, inner := range promoted {
		for name, t := range inner.exact {
			if _, ok := fields.exact[name]; !ok {
				fields.exact[name] = t
			}
		}
		fields.loose = append(fields.loose, inner.loose...)
	}
	cache.Store(t, fields)
	return fields
}
