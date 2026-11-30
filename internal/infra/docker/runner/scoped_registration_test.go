package runner

import "testing"

func TestMatchesGitHubRegistrationWithUTF8Marker(t *testing.T) {
	const record = `{"agentId":24,"agentName":"qa-runner"}`
	for _, prefix := range []string{"", "\xef\xbb\xbf"} {
		data := []byte(prefix + record)
		if !matchesGitHubRegistration(data, 24, "qa-runner") {
			t.Fatal("valid registration rejected")
		}
		if matchesGitHubRegistration(data, 25, "qa-runner") || matchesGitHubRegistration(data, 24, "another-runner") {
			t.Fatal("mismatched registration accepted")
		}
	}
	if matchesGitHubRegistration([]byte("\xef\xbb\xbf{"), 24, "qa-runner") {
		t.Fatal("malformed registration accepted")
	}
}
