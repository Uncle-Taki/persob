package main

import "testing"

func TestParseCommandRejectsInvalidInputBeforeConfigurationLoad(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "unknown command", args: []string{"not-a-command"}},
		{name: "runtime command arguments", args: []string{"api", "unexpected"}},
		{name: "migration arguments", args: []string{"migrate", "unexpected"}},
		{name: "missing retention confirmation", args: []string{"retention-apply"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseCommand(tc.args); err == nil {
				t.Fatalf("parseCommand(%q) unexpectedly succeeded", tc.args)
			}
		})
	}
}

func TestParseCommandAcceptsExplicitPreparationAndRuntimeCommands(t *testing.T) {
	for _, name := range []string{"migrate", "mongo-prepare", "queue-prepare", "maintenance", "api", "worker", "all"} {
		t.Run(name, func(t *testing.T) {
			got, err := parseCommand([]string{name})
			if err != nil || got.name != name {
				t.Fatalf("parseCommand(%q) = %+v, %v", name, got, err)
			}
		})
	}
}
