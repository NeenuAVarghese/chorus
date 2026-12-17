// Command release-archive packages and verifies one Chorus release download.
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// releaseEntry declares the name and permission bits published for one file.
type releaseEntry struct {
	name string
	mode int64
}

// releaseEntries lists the published files in archive order.
var releaseEntries = [...]releaseEntry{
	{name: "chorus", mode: 0o755},
	{name: "README.md", mode: 0o644},
	{name: "LICENSE", mode: 0o644},
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "Usage: release-archive STAGE_DIR ARCHIVE")
		os.Exit(2)
	}
	if err := createArchive(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintf(os.Stderr, "Package release archive: %v\n", err)
		os.Exit(1)
	}
}

// createArchive writes and checks an archive before the caller can publish it.
func createArchive(stage, destination string) (err error) {
	file, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	if err := writeArchive(file, stage); err != nil {
		return err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return checkArchive(file, stage)
}

// writeArchive encodes only the declared headers and file contents.
func writeArchive(dst io.Writer, stage string) (err error) {
	compressed := gzip.NewWriter(dst)
	defer func() { err = errors.Join(err, compressed.Close()) }()
	archive := tar.NewWriter(compressed)
	defer func() { err = errors.Join(err, archive.Close()) }()
	for _, entry := range releaseEntries {
		if err := writeEntry(archive, stage, entry); err != nil {
			return err
		}
	}
	return nil
}

// writeEntry takes the size and bytes from the staged file, leaving filesystem
// ownership, timestamps, and extended attributes out of the archive header.
func writeEntry(archive *tar.Writer, stage string, entry releaseEntry) (err error) {
	file, err := os.Open(filepath.Join(stage, entry.name))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s must be a regular file", entry.name)
	}
	header := &tar.Header{
		Name:     entry.name,
		Size:     info.Size(),
		Mode:     entry.mode,
		Typeflag: tar.TypeReg,
		Format:   tar.FormatUSTAR,
	}
	if err := archive.WriteHeader(header); err != nil {
		return fmt.Errorf("write %s header: %w", entry.name, err)
	}
	if _, err := io.Copy(archive, file); err != nil {
		return fmt.Errorf("copy %s: %w", entry.name, err)
	}
	return nil
}

// checkArchive reads the generated archive and checks its portable file
// headers, staged contents, and gzip checksum.
func checkArchive(src io.Reader, stage string) (err error) {
	compressed, err := gzip.NewReader(src)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, compressed.Close()) }()
	archive := tar.NewReader(compressed)
	for _, entry := range releaseEntries {
		if err := checkEntry(archive, stage, entry); err != nil {
			return err
		}
	}
	if _, err := archive.Next(); !errors.Is(err, io.EOF) {
		if err != nil {
			return fmt.Errorf("read archive end: %w", err)
		}
		return errors.New("unexpected extra archive entry")
	}
	if trailing, err := io.Copy(io.Discard, compressed); err != nil {
		return fmt.Errorf("read gzip trailer: %w", err)
	} else if trailing != 0 {
		return errors.New("unexpected data after archive end")
	}
	return nil
}

// checkEntry requires the expected regular file with portable metadata and the
// exact bytes of the staged input.
func checkEntry(archive *tar.Reader, stage string, entry releaseEntry) (err error) {
	header, err := archive.Next()
	if err != nil {
		return fmt.Errorf("read %s header: %w", entry.name, err)
	}
	if header.Name != entry.name || header.Typeflag != tar.TypeReg || header.Mode != entry.mode ||
		header.Format != tar.FormatUSTAR || header.Uid != 0 || header.Gid != 0 ||
		header.Uname != "" || header.Gname != "" {
		return fmt.Errorf("unexpected archive header for %s", entry.name)
	}
	file, err := os.Open(filepath.Join(stage, entry.name))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	actual, expected := sha256.New(), sha256.New()
	if _, err := io.Copy(actual, archive); err != nil {
		return fmt.Errorf("read archived %s: %w", entry.name, err)
	}
	if _, err := io.Copy(expected, file); err != nil {
		return fmt.Errorf("read staged %s: %w", entry.name, err)
	}
	if !bytes.Equal(actual.Sum(nil), expected.Sum(nil)) {
		return fmt.Errorf("archive contents differ for %s", entry.name)
	}
	return nil
}
