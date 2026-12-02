package api

// RemoteAgentSetupStatus reports the Controller's enrollment configuration
// and activation state.
type RemoteAgentSetupStatus struct {
	State         string `json:"state" enum:"unconfigured,applying,ready,failed"`
	ListenAddress string `json:"listen_address,omitempty"`
	ServerName    string `json:"server_name,omitempty"`
	AgentImage    string `json:"agent_image,omitempty"`
	AgentRelease  string `json:"agent_release,omitempty"`
	Detail        string `json:"detail,omitempty"`
}

// RemoteAgentSetupRequest selects the Controller's private enrollment address.
type RemoteAgentSetupRequest struct {
	ListenAddress string `json:"listen_address" minLength:"1" maxLength:"45" doc:"Private IP address on the Controller host, without a port."`
	ServerName    string `json:"server_name,omitempty" maxLength:"253" doc:"Advertised DNS name. Defaults to the listen address."`
	AgentRelease  string `json:"agent_release,omitempty" maxLength:"100" doc:"Published Agent release tag, such as agent/v0.0.2."`
	AgentImage    string `json:"agent_image,omitempty" maxLength:"512" doc:"Digest-pinned Agent image. Defaults to the Controller's current Agent image selection."`
}
