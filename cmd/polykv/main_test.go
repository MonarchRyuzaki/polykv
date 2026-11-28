package main

import (
	"flag"
	"strings"
	"testing"
)

func newTestFlagSet(t *testing.T, args []string) *flag.FlagSet {
	t.Helper()
	fs := flag.NewFlagSet("polykv-test", flag.ContinueOnError)
	fs.Int("port", 6380, "")
	fs.String("engine", "bitcask", "")
	fs.String("dir", "./data", "")
	fs.Bool("sync", true, "")
	fs.Int64("max-file-size", 64*1024*1024, "")
	fs.String("compact-interval", "5m", "")
	fs.Int("compact-min-files", 4, "")
	fs.Float64("compact-dead-ratio", 0.4, "")
	fs.String("checkpoint-interval", "30s", "")
	fs.String("vacuum-interval", "10s", "")

	if err := fs.Parse(args); err != nil {
		t.Fatalf("fs.Parse failed: %v", err)
	}
	return fs
}

func TestValidateEngineFlags(t *testing.T) {
	tests := []struct {
		name    string
		engine  string
		args    []string
		wantErr string
	}{
		{
			name:   "common flags on bitcask",
			engine: "bitcask",
			args:   []string{"-engine=bitcask", "-port=6381", "-dir=./tmp", "-sync=false"},
		},
		{
			name:   "common flags on ryudb",
			engine: "ryudb",
			args:   []string{"-engine=ryudb", "-port=6381", "-checkpoint-interval=10s", "-vacuum-interval=5s"},
		},
		{
			name:    "bitcask sync flag rejected on ryudb",
			engine:  "ryudb",
			args:    []string{"-engine=ryudb", "-sync=false"},
			wantErr: "flag -sync is only supported when -engine=bitcask",
		},
		{
			name:    "ryudb vacuum flag rejected on bitcask",
			engine:  "bitcask",
			args:    []string{"-engine=bitcask", "-vacuum-interval=5s"},
			wantErr: "flag -vacuum-interval is only supported when -engine=ryudb",
		},
		{
			name:    "unknown engine rejected",
			engine:  "lsm",
			args:    []string{"-engine=lsm"},
			wantErr: "unknown engine",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fs := newTestFlagSet(t, tc.args)
			err := validateEngineFlags(tc.engine, fs)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}
