// Package operatorchatknowledge searches installed Groundplane operator documentation.
package operatorchatknowledge

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

const snippetLimit = 1_600
const resultLimit = 5
const readLimit = 8_000

type Topic struct {
	Path    string `json:"path"`
	Heading string `json:"heading"`
	Excerpt string `json:"excerpt"`
}

type section struct {
	Topic
	body string
	text string
}

type Reference struct {
	version        string
	consoleMatches func() bool
	sections       []section
}

func New(files fs.FS, version string, consoleMatches func() bool) (*Reference, error) {
	reference := &Reference{version: version, consoleMatches: consoleMatches}
	err := fs.WalkDir(files, ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() || path.Ext(name) != ".md" {
			return walkErr
		}
		raw, err := fs.ReadFile(files, name)
		if err != nil {
			return err
		}
		reference.sections = append(reference.sections, documentSections(name, string(raw))...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(reference.sections) == 0 {
		return nil, fmt.Errorf("embedded Groundplane operator reference is empty")
	}
	return reference, nil
}

func (reference *Reference) ConsoleGuidanceAvailable() bool {
	return reference.consoleMatches != nil && reference.consoleMatches()
}

func (reference *Reference) Primer(consoleGuidance bool) string {
	primer := fmt.Sprintf(
		"You are the operator assistant for Groundplane %s. "+
			"Groundplane groups tenants into projects, environments, and services. "+
			"The Controller owns desired state and publishes Tasks. Agents execute work on registered Hosts. "+
			"A Blueprint describes desired configuration, while Releases and observations describe serving runtime. "+
			"Search the installed Groundplane reference for API, CLI, Blueprint, and operator instructions. "+
			"Use live tools for current state. Cite the reference path when using it.",
		reference.version,
	)
	if consoleGuidance {
		return primer + " Console navigation guidance matches the active bundle."
	}
	return primer + " The active Console bundle could not be matched to the navigation reference. " +
		"Use Controller API or CLI guidance and avoid prescribing specific Console navigation steps."
}

// AddCLI adds the command tree from the same binary source used by the CLI.
// Initialization completes before requests are exposed.
func (reference *Reference) AddCLI(markdown string) {
	reference.sections = append(reference.sections, documentSections("cli-reference", markdown)...)
}

// AddOpenAPI indexes the actual installed Controller's wire API.
func (reference *Reference) AddOpenAPI(raw []byte) error {
	var spec struct {
		Paths      map[string]map[string]json.RawMessage `json:"paths"`
		Components struct {
			Schemas map[string]json.RawMessage `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		return err
	}
	var paths []string
	for name := range spec.Paths {
		paths = append(paths, name)
	}
	slices.Sort(paths)
	for _, name := range paths {
		for _, method := range []string{"get", "post", "put", "patch", "delete"} {
			operation := spec.Paths[name][method]
			if len(operation) == 0 {
				continue
			}
			var fields struct {
				ID          string `json:"operationId"`
				Summary     string `json:"summary"`
				Description string `json:"description"`
			}
			if err := json.Unmarshal(operation, &fields); err != nil {
				return err
			}
			title := strings.ToUpper(method) + " " + name
			text := fields.ID + " " + fields.Summary + "\n" + fields.Description + "\n" + string(operation)
			reference.addSection("openapi.json", title, text)
		}
	}
	var names []string
	for name := range spec.Components.Schemas {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		reference.addSection("openapi.json", "Schema "+name, string(spec.Components.Schemas[name]))
	}
	return nil
}

func (reference *Reference) addSection(path, heading, body string) {
	topic := Topic{Path: path, Heading: heading, Excerpt: excerpt(body)}
	reference.sections = append(reference.sections, section{Topic: topic, body: strings.ToLower(body), text: body})
}

type Passage struct {
	Text       string `json:"text"`
	NextOffset int    `json:"next_offset,omitempty"`
}

func (reference *Reference) Read(path, heading string, offset int) (Passage, bool) {
	consoleGuidance := reference.ConsoleGuidanceAvailable()
	for _, candidate := range reference.sections {
		if candidate.Path != path || candidate.Heading != heading || !candidate.available(consoleGuidance) {
			continue
		}
		body := candidate.text
		if offset < 0 || offset > len(body) || offset < len(body) && !utf8.RuneStart(body[offset]) {
			return Passage{}, false
		}
		end := min(offset+readLimit, len(body))
		for end < len(body) && !utf8.RuneStart(body[end]) {
			end--
		}
		passage := Passage{Text: body[offset:end]}
		if end < len(body) {
			passage.NextOffset = end
		}
		return passage, true
	}
	return Passage{}, false
}

func (reference *Reference) Search(query string) []Topic {
	consoleGuidance := reference.ConsoleGuidanceAvailable()
	terms := strings.FieldsFunc(strings.ToLower(query), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	terms = slices.DeleteFunc(terms, func(term string) bool { return len(term) < 3 })
	slices.Sort(terms)
	terms = slices.Compact(terms)
	type match struct {
		index int
		score int
	}
	var matches []match
	for index, candidate := range reference.sections {
		if !candidate.available(consoleGuidance) {
			continue
		}
		score := 0
		heading := strings.ToLower(candidate.Heading + " " + candidate.Path)
		for _, term := range terms {
			score += min(strings.Count(candidate.body, term), 4)
			if strings.Contains(heading, term) {
				score += 8
			}
		}
		if score > 0 {
			matches = append(matches, match{index: index, score: score})
		}
	}
	slices.SortStableFunc(matches, func(a, b match) int { return b.score - a.score })
	results := make([]Topic, 0, min(len(matches), resultLimit))
	for _, candidate := range matches[:min(len(matches), resultLimit)] {
		results = append(results, reference.sections[candidate.index].Topic)
	}
	return results
}

func (candidate section) available(consoleGuidance bool) bool {
	if consoleGuidance {
		return true
	}
	switch candidate.Path {
	case "console-ux.md", "features/console-and-api.md":
		return false
	case "openapi.json", "cli-reference":
		return true
	}
	return !strings.Contains(strings.ToLower(candidate.Heading), "console")
}

func documentSections(name, raw string) []section {
	var sections []section
	var lines []string
	heading := ""
	inFence := false
	flush := func() {
		body := strings.TrimSpace(strings.Join(lines, "\n"))
		if heading != "" && body != "" {
			topic := Topic{Path: name, Heading: heading, Excerpt: excerpt(body)}
			sections = append(sections, section{Topic: topic, body: strings.ToLower(body), text: body})
		}
		lines = lines[:0]
	}
	for _, line := range strings.Split(raw, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") {
			inFence = !inFence
		}
		title := strings.TrimLeft(line, "#")
		if !inFence && title != line && strings.HasPrefix(title, " ") {
			flush()
			heading = strings.TrimSpace(title)
			continue
		}
		lines = append(lines, line)
	}
	flush()
	return sections
}

func excerpt(body string) string {
	if len(body) <= snippetLimit {
		return body
	}
	end := snippetLimit
	for end > 0 && !utf8.RuneStart(body[end]) {
		end--
	}
	return body[:end] + "…"
}
