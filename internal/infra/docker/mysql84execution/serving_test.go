package mysql84execution

import "testing"

func TestServingPrimaryRequiresOneSupportedWritableServerRow(t *testing.T) {
	const uuid = "e8c58501-4cd7-11ee-8179-00155d0e0025"
	const version = "8.4.4"
	row := version + "\t" + uuid + "\t0\t0\n"
	if got, err := servingPrimaryVersion([]byte(row), uuid); err != nil || got != version {
		t.Fatalf("writable primary observation failed: %q, %v", got, err)
	}
	for _, mutated := range []string{
		"8.0.4\t" + uuid + "\t0\t0\n",
		version + "\te8c58502-4cd7-11ee-8179-00155d0e0025\t0\t0\n",
		version + "\t" + uuid + "\t1\t0\n",
		version + "\t" + uuid + "\t0\t1\n",
		version + "\t" + uuid + "\t0\t0",
		row + row,
	} {
		if got, err := servingPrimaryVersion([]byte(mutated), uuid); err == nil || got != "" {
			t.Fatal("foreign, read-only or malformed server observation was accepted")
		}
	}
}
