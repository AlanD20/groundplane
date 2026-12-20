package blueprintparser

import "gopkg.in/yaml.v3"

// Node presence distinguishes omitted alias fields from explicit empty values.
func validateEntryReferenceNodes(root *yaml.Node) error {
	for index := 0; index+1 < len(root.Content); index += 2 {
		if root.Content[index].Value != "x-gp-entry" {
			continue
		}
		var entries map[string]map[string]yaml.Node
		if root.Content[index+1].Decode(&entries) != nil {
			return validationError("x-gp-entry must be an Entry mapping")
		}
		for _, entry := range entries {
			source, present := entry["source"]
			if !present {
				continue
			}
			var fields map[string]yaml.Node
			if source.Decode(&fields) != nil {
				return validationError("x-gp-entry source must be a mapping")
			}
			reference, present := fields["entry_ref"]
			if !present {
				continue
			}
			resolved := resolvedYAMLNode(&reference)
			if len(fields) != 1 || resolved.Kind != yaml.ScalarNode || resolved.Tag != "!!str" || resolved.Value == "" {
				return validationError("x-gp-entry entry_ref must be the sole source and name an Environment variable")
			}
			_, hasSecret := entry["secret"]
			_, hasEncryption := entry["encryption"]
			if hasSecret || hasEncryption {
				return validationError("x-gp-entry aliases inherit secret and encryption from their source")
			}
		}
	}
	return nil
}
