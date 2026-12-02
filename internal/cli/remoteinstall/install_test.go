package remoteinstall

import (
	"errors"
	"strings"
	"testing"
)

func TestReadRegistrationSecretFromStdin(t *testing.T) {
	const token = "registration-secret"
	maximumToken := strings.Repeat("x", maximumRegistrationToken)
	for _, tt := range []struct {
		name  string
		input string
		want  string
	}{
		{name: "plain", input: token, want: token},
		{name: "line", input: token + "\n", want: token},
		{name: "maximum with CRLF", input: maximumToken + "\r\n", want: maximumToken},
		{name: "empty", input: "\n"},
		{name: "multiple lines", input: token + "\n" + token + "\n"},
		{name: "oversized", input: maximumToken + "extra\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			secret, err := readRegistrationSecret(strings.NewReader(tt.input))
			defer clear(secret)
			if tt.want == "" {
				if err == nil || secret != nil {
					t.Fatal("wanted an error and no registration secret")
				}
				return
			}
			if err != nil || string(secret) != tt.want {
				t.Fatal("could not read the registration secret")
			}
		})
	}
}

func TestRegistrationSecretInputIsBounded(t *testing.T) {
	input := strings.NewReader(strings.Repeat("x", 4096))
	secret, err := readRegistrationSecret(input)
	if err == nil || secret != nil || input.Len() == 0 {
		t.Fatal("oversized stdin must be rejected before draining it")
	}
}

type failingRegistrationReader struct{}

func (failingRegistrationReader) Read([]byte) (int, error) {
	return 0, errors.New("private input")
}

func TestRegistrationSecretInputErrorDoesNotExposeReaderError(t *testing.T) {
	secret, err := readRegistrationSecret(failingRegistrationReader{})
	if err == nil || secret != nil || strings.Contains(err.Error(), "private input") {
		t.Fatal("stdin errors must not return any input or reader diagnostics")
	}
}
