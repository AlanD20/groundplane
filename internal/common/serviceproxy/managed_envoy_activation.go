package serviceproxy

import (
	"bytes"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// Compare the saved route and restart discovery files while holding a
// container-local kernel lock. A Docker exec can outlive its Agent request.
// The check inside the lock prevents an older exec from publishing over a
// later cutover. Known mixed files can be completed after interrupted renames.
const envoyActivateManaged = `
umask 077
root=` + EnvoyRuntimeDirectory + `
test -d "$root"
test ! -L "$root"
tmp="$(mktemp -d "$root/.switch.XXXXXXXX")"
trap 'rm -rf -- "$tmp"' EXIT
cat > "$tmp/input"
sed -n '1p' "$tmp/input" > "$tmp/bootstrap"
sed -n '2p' "$tmp/input" > "$tmp/before-clusters"
sed -n '3p' "$tmp/input" > "$tmp/before-routing"
sed -n '4p' "$tmp/input" > "$tmp/after-clusters"
sed -n '5p' "$tmp/input" > "$tmp/after-routing"
test -s "$tmp/after-clusters"
test -s "$tmp/after-routing"
test ! -L "$root/.route.lock"
exec 9>> "$root/.route.lock"
flock -x -w 5 9
for target in bootstrap clusters routing; do
    test -f "$root/$target.json"
    test ! -L "$root/$target.json"
done
cmp -s "$tmp/bootstrap" "$root/bootstrap.json"
if ! cmp -s "$tmp/before-clusters" "$root/clusters.json"; then
    cmp -s "$tmp/after-clusters" "$root/clusters.json"
fi
if ! cmp -s "$tmp/before-routing" "$root/routing.json"; then
    cmp -s "$tmp/after-routing" "$root/routing.json"
fi
if cmp -s "$tmp/after-clusters" "$root/clusters.json" && cmp -s "$tmp/after-routing" "$root/routing.json"; then
    exit 0
fi
sync
mv -f "$tmp/after-routing" "$root/routing.json"
mv -f "$tmp/after-clusters" "$root/clusters.json"
sync
`

func PrepareManagedEnvoyActivation(before, after RuntimeSource) (Activation, error) {
	beforeLines := bytes.Split(before.Content, []byte{'\n'})
	afterLines := bytes.Split(after.Content, []byte{'\n'})
	if len(beforeLines) != 4 || len(afterLines) != 4 || len(beforeLines[3]) != 0 || len(afterLines[3]) != 0 ||
		len(beforeLines[0]) == 0 || !bytes.Equal(beforeLines[0], afterLines[0]) ||
		len(beforeLines[1]) == 0 || len(beforeLines[2]) == 0 || len(afterLines[1]) == 0 || len(afterLines[2]) == 0 {
		return Activation{}, errs.New(
			errs.KindValidationFailed,
			"Managed Envoy activation requires the captured route and unchanged listener",
		)
	}
	input := bytes.Join(
		[][]byte{beforeLines[0], beforeLines[1], beforeLines[2], afterLines[1], afterLines[2], nil},
		[]byte{'\n'},
	)
	return Activation{User: "envoy", Command: []string{"sh", "-ec", envoyActivateManaged}, Input: input}, nil
}
