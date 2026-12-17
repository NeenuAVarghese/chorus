package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReleaseArchiveChecksPortableFiles(t *testing.T) {
	stage := t.TempDir()
	for _, name := range []string{"chorus", "README.md", "LICENSE"} {
		if err := os.WriteFile(filepath.Join(stage, name), []byte("sample file: "+name), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// Packaging fixes the mode of the staged binary and documents before
	// checking the saved download.
	destination := filepath.Join(t.TempDir(), "release.tar.gz")
	if err := createArchive(stage, destination); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name   string
		change func(*tar.Header)
		want   string
	}{
		{
			name:   "AppleDouble",
			change: func(header *tar.Header) { header.Name = "._chorus" },
			want:   "unexpected archive header",
		},
		{
			name: "local account",
			change: func(header *tar.Header) {
				header.Uid = 501
				header.Gname = "example"
			},
			want: "unexpected archive header",
		},
		{
			name: "extended attribute",
			change: func(header *tar.Header) {
				header.Format = tar.FormatPAX
				header.PAXRecords = map[string]string{"SCHILY.xattr.user.fixture": "test"}
			},
			want: "unexpected archive header",
		},
		{
			name:   "changed contents",
			change: func(header *tar.Header) { header.Size = 1 },
			want:   "archive contents differ",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var input bytes.Buffer
			compressed := gzip.NewWriter(&input)
			writer := tar.NewWriter(compressed)
			header := &tar.Header{
				Name:     "chorus",
				Typeflag: tar.TypeReg,
				Mode:     0o755,
				Size:     int64(len("sample file: chorus")),
				Format:   tar.FormatUSTAR,
			}
			tc.change(header)
			if err := writer.WriteHeader(header); err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(writer, "sample file: chorus"[:header.Size]); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			if err := compressed.Close(); err != nil {
				t.Fatal(err)
			}
			if err := checkArchive(&input, stage); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("checkArchive() = %v; want an error containing %q", err, tc.want)
			}
		})
	}
}
