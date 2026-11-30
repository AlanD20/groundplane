package handlers

type gitDeliveryFeatures interface {
	GitGroupRuns() GitGroupRunOperator
	ProjectPreviews() ProjectPreviewOperator
}

func (server *Server) registerGitDeliveryFeatures(options Options) {
	group, preview := options.GitGroupRuns, options.ProjectPreview
	if delivery, ok := options.GitDelivery.(gitDeliveryFeatures); ok {
		if group == nil {
			group = delivery.GitGroupRuns()
		}
		if preview == nil {
			preview = delivery.ProjectPreviews()
		}
	}
	server.registerGitGroupRuns(group)
	server.registerProjectPreview(preview)
}
