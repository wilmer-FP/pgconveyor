package schema

import (
	"strings"
	"testing"
	"testing/fstest"
)

func TestEmbeddedMigrationsAreValid(t *testing.T) {
	migrations, err := Migrations()
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) == 0 {
		t.Fatal("no migrations embedded")
	}
	if migrations[0].Name != "0001_create_jobs" {
		t.Errorf("first migration = %q", migrations[0].Name)
	}
	for _, m := range migrations {
		if len(m.Checksum) != 64 {
			t.Errorf("%s: checksum %q is not a SHA-256 hex digest", m.Name, m.Checksum)
		}
		if strings.Contains(m.SQL, "\r") {
			t.Errorf("%s: contains CR; line endings must be LF so checksums match on every platform", m.Name)
		}
	}
}

func TestBootstrapIsEmbedded(t *testing.T) {
	if !strings.Contains(Bootstrap(), "conveyor.schema_migrations") {
		t.Fatal("bootstrap does not create schema_migrations")
	}
}

func TestLoad(t *testing.T) {
	file := func(s string) *fstest.MapFile { return &fstest.MapFile{Data: []byte(s)} }

	tests := []struct {
		name    string
		files   fstest.MapFS
		want    []string
		wantErr string
	}{
		{
			name:  "sorted by version",
			files: fstest.MapFS{"m/0002_b.sql": file("b"), "m/0001_a.sql": file("a")},
			want:  []string{"0001_a", "0002_b"},
		},
		{
			name:    "gap",
			files:   fstest.MapFS{"m/0001_a.sql": file("a"), "m/0003_c.sql": file("c")},
			wantErr: "expected version 2",
		},
		{
			name:    "duplicate version",
			files:   fstest.MapFS{"m/0001_a.sql": file("a"), "m/0001_b.sql": file("b")},
			wantErr: "expected version 2",
		},
		{
			name:    "does not start at one",
			files:   fstest.MapFS{"m/0002_b.sql": file("b")},
			wantErr: "expected version 1",
		},
		{
			name:    "bad name",
			files:   fstest.MapFS{"m/1_a.sql": file("a")},
			wantErr: "unexpected file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := load(tt.files, "m")
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, m := range got {
				names = append(names, m.Name)
			}
			if strings.Join(names, ",") != strings.Join(tt.want, ",") {
				t.Fatalf("got %v, want %v", names, tt.want)
			}
		})
	}
}
