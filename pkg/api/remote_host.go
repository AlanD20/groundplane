package api

import "time"

// RemoteHost is the operator view of one Host's enrollment. The currently
// running work and network availability are independent of enrollment.
type RemoteHost struct {
	ID               string                        `json:"id"`
	Name             string                        `json:"name"`
	State            string                        `json:"state" enum:"unenrolled,enrolling,enrolled"`
	AgentID          string                        `json:"agent_id,omitempty"`
	Generation       uint64                        `json:"generation"`
	CredentialExpiry *time.Time                    `json:"credential_expiry,omitempty"`
	Connected        bool                          `json:"connected"`
	Registration     *RemoteHostRegistrationStatus `json:"registration,omitempty"`
}

type RemoteHostRegistrationStatus struct {
	ID        string    `json:"id"`
	ExpiresAt time.Time `json:"expires_at"`
}

type RemoteHostRegistrationRequest struct {
	ExpectedGeneration uint64 `json:"expected_generation"`
}

type RemoteHostRegistration struct {
	Host           RemoteHost `json:"host"`
	RegistrationID string     `json:"registration_id"`
	InstallCommand string     `json:"install_command"`
	Secret         string     `json:"secret"`
	ExpiresAt      time.Time  `json:"expires_at"`
}

type RemoteHostCreateRequest struct {
	Name string `json:"name" minLength:"1" maxLength:"253"`
}
