package model

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

// UnmarshalJSON accepts only the exact property names secret, prefix and
// allowed_secrets, each at most once, as the workflow schema does. encoding/json
// alone would read ALLOWED_SECRETS as allowed_secrets and keep the last of two
// repeated names, so a published allowlist could differ from the one that was
// reviewed. Explicit null fields (such as allowed_secrets: null) are rejected
// instead of collapsing to omitted zero values.
func (h *SecretHeader) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("secret header must be an object")
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return fmt.Errorf("secret header must be an object")
	}
	fields := map[string]json.RawMessage{}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		name, _ := token.(string)
		switch name {
		case "secret", "prefix", "allowed_secrets":
		default:
			return fmt.Errorf("json: unknown field %q in secret header", name)
		}
		if _, repeated := fields[name]; repeated {
			return fmt.Errorf("secret header repeats field %q", name)
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return err
		}
		fields[name] = value
	}
	if _, err := decoder.Token(); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return fmt.Errorf("unexpected trailing data in secret header")
	}
	raw := struct{ Secret, Prefix, AllowedSecrets json.RawMessage }{fields["secret"], fields["prefix"], fields["allowed_secrets"]}
	var parsed SecretHeader
	if len(raw.Secret) > 0 {
		if bytes.Equal(bytes.TrimSpace(raw.Secret), []byte("null")) {
			return fmt.Errorf("secret must be a string")
		}
		if err := json.Unmarshal(raw.Secret, &parsed.Secret); err != nil {
			return err
		}
	}
	if len(raw.Prefix) > 0 {
		if bytes.Equal(bytes.TrimSpace(raw.Prefix), []byte("null")) {
			return fmt.Errorf("prefix must be a string")
		}
		if err := json.Unmarshal(raw.Prefix, &parsed.Prefix); err != nil {
			return err
		}
	}
	if len(raw.AllowedSecrets) > 0 {
		if bytes.Equal(bytes.TrimSpace(raw.AllowedSecrets), []byte("null")) {
			return fmt.Errorf("allowed_secrets must be an array of secret names")
		}
		var items []json.RawMessage
		if err := json.Unmarshal(raw.AllowedSecrets, &items); err != nil {
			return err
		}
		parsed.AllowedSecrets = make([]string, len(items))
		for i, item := range items {
			if bytes.Equal(bytes.TrimSpace(item), []byte("null")) {
				return fmt.Errorf("allowed_secrets entries must be strings")
			}
			if err := json.Unmarshal(item, &parsed.AllowedSecrets[i]); err != nil {
				return err
			}
		}
	}
	*h = parsed
	return nil
}
