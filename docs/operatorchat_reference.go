// Package docs embeds the operator documentation from the same source revision
// as the installed Controller.
package docs

import (
	"embed"
	"io/fs"
)

//go:embed mvp.md api-cli.md blueprint.md deployment.md console-ux.md features/*.md
var operatorReference embed.FS

func OperatorReference() fs.FS { return operatorReference }
