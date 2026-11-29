package otlp

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

func TestSecretNeverPrintsItsValue(t *testing.T) {
	const token = "sentinel-leak-canary-717"
	value, err := bearerHeader(token)
	if err != nil {
		t.Fatal(err)
	}
	if value.reveal() != "Bearer "+token {
		t.Fatalf("reveal() = %q", value.reveal())
	}
	forms := []string{
		token,
		base64.StdEncoding.EncodeToString([]byte("Bearer " + token)),
		hex.EncodeToString([]byte(token)),
	}
	nested := struct{ Header secret }{value}
	unexported := struct{ header secret }{value}
	var outputs []string
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%10.3s", "%T"} {
		outputs = append(outputs,
			fmt.Sprintf(verb, value), fmt.Sprintf(verb, &value),
			fmt.Sprintf(verb, nested), fmt.Sprintf(verb, unexported))
	}
	outputs = append(outputs, value.String(), value.GoString())
	for _, marshal := range []func(any) ([]byte, error){json.Marshal, func(v any) ([]byte, error) { return value.MarshalText() }} {
		encoded, err := marshal(nested)
		if err != nil {
			t.Fatal(err)
		}
		outputs = append(outputs, string(encoded))
	}
	var text, structured bytes.Buffer
	slog.New(slog.NewTextHandler(&text, nil)).Info("probe", "header", value)
	slog.New(slog.NewJSONHandler(&structured, nil)).Info("probe", "header", value)
	outputs = append(outputs, text.String(), structured.String())
	for _, out := range outputs {
		for _, form := range forms {
			if strings.Contains(out, form) {
				t.Fatalf("secret leaks %q in %q", form, out)
			}
		}
	}
	if got := fmt.Sprintf("%v", value); got != Redacted {
		t.Fatalf("%%v = %q", got)
	}
	if empty, _ := bearerHeader(""); empty.reveal() != "" {
		t.Fatalf("an absent token reveals %q", empty.reveal())
	}
}
