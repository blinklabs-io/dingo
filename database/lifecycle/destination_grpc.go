// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/plugin/backuprpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	backupChunkSize    = 64 * 1024
	backupListPageSize = 100
)

// ResolveExternal starts the selected external destination on host. The
// external factory takes precedence over a compiled-in factory for its scheme.
func (r *DestinationRegistry) ResolveExternal(
	ctx context.Context, host *plugin.Host, selection plugin.Selection,
) error {
	if r == nil || (selection.Provider == "" && len(selection.Config) == 0) {
		return nil
	}
	factory, err := plugin.Resolve[CloudDestinationFactory](
		ctx, host, plugin.CapabilityStorageBackup,
		selection.Provider, selection.Config, struct{}{},
	)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.types[selection.Provider] = factory
	return nil
}

// RegisterExternalDestination registers an external storage.backup provider.
// The provider's name is also the destination URI scheme.
func RegisterExternalDestination(host *plugin.Host, scheme string) error {
	parsed, err := url.Parse(scheme + "://backup")
	if err != nil || scheme == "" || parsed.Scheme != scheme {
		return fmt.Errorf("invalid backup destination scheme %q", scheme)
	}
	return plugin.RegisterExternal[CloudDestinationFactory, struct{}](
		host,
		plugin.Descriptor{
			Capability: plugin.CapabilityStorageBackup,
			Name:       scheme,
		},
		func(conn grpc.ClientConnInterface) CloudDestinationFactory {
			client := backuprpc.NewBackupDestinationClient(conn)
			return func(uri *url.URL) (CloudDestination, error) {
				return &grpcDestination{uri: *uri, client: client}, nil
			}
		},
	)
}

type grpcDestination struct {
	uri    url.URL
	client backuprpc.BackupDestinationClient
}

func (d *grpcDestination) UploadDir(ctx context.Context, dir string) error {
	upload, err := d.uploadAuthenticatedSnapshot(ctx, dir)
	if err != nil {
		return err
	}
	return upload.close()
}

func (d *grpcDestination) uploadAuthenticatedSnapshot(
	ctx context.Context, dir string, opts ...ManifestOption,
) (result snapshotUploadResult, retErr error) {
	limit, err := manifestByteLimit(opts)
	if err != nil {
		return snapshotUploadResult{}, err
	}
	files, manifest, root, err := openSnapshotUploadFiles(
		ctx,
		dir,
		limit,
		opts...)
	if err != nil {
		return snapshotUploadResult{}, err
	}
	defer finishSnapshotUpload(files, root, &result, &retErr)
	if err := forEachSnapshotUploadFile(
		ctx, root, files,
		func(ctx context.Context, file snapshotUploadFile, f *os.File) error {
			if err := d.putObject(ctx, file.name, f); err != nil {
				return fmt.Errorf("upload backup object %q: %w", file.name, err)
			}
			return nil
		},
	); err != nil {
		return snapshotUploadResult{}, err
	}
	return snapshotUploadResult{manifest: manifest, root: root}, nil
}

func (d *grpcDestination) putObject(
	ctx context.Context, name string, src io.Reader,
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := d.client.PutObject(ctx)
	if err != nil {
		return err
	}
	err = stream.Send(&backuprpc.PutObjectRequest{
		Part: &backuprpc.PutObjectRequest_Object{
			Object: &backuprpc.Object{Uri: d.uri.String(), Name: name},
		},
	})
	if err == nil {
		buf := make([]byte, backupChunkSize)
		for {
			n, readErr := src.Read(buf)
			if n > 0 {
				err = stream.Send(&backuprpc.PutObjectRequest{
					Part: &backuprpc.PutObjectRequest_Data{Data: slices.Clone(buf[:n])},
				})
				if err != nil {
					break
				}
			}
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil {
				return readErr
			}
		}
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	// Send can return EOF when the server terminates early. CloseAndRecv
	// retrieves its status, including the provider's reason for rejection.
	_, responseErr := stream.CloseAndRecv()
	return errors.Join(err, responseErr)
}

type backupObjectReader struct {
	stream     grpc.ServerStreamingClient[backuprpc.ObjectChunk]
	chunk      bytes.Reader
	remaining  int64
	limitError error
}

func (r *backupObjectReader) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if r.chunk.Len() > 0 {
		return r.chunk.Read(dst)
	}
	frame, err := r.stream.Recv()
	if err != nil {
		code := status.Code(err)
		if code == codes.NotFound {
			return 0, fmt.Errorf("%w: %w", ErrCloudSnapshotNotFound, err)
		}
		if code == codes.OutOfRange {
			return 0, fmt.Errorf("%w: %w", r.limitError, err)
		}
		return 0, err
	}
	data := frame.GetData()
	if int64(len(data)) > r.remaining {
		return 0, r.limitError
	}
	if len(data) == 0 || len(data) > backupChunkSize {
		return 0, errors.New("invalid backup object chunk size")
	}
	r.remaining -= int64(len(data))
	r.chunk.Reset(data)
	return r.chunk.Read(dst)
}

// receiveObject cancels the stream even when the consumer stops reading
// early, for example when the file can't be created or exceeds its limit.
func (d *grpcDestination) receiveObject(
	ctx context.Context,
	name string,
	maxBytes int64,
	limitError error,
	consume func(io.Reader) error,
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := d.client.GetObject(ctx, &backuprpc.GetObjectRequest{
		Object:   &backuprpc.Object{Uri: d.uri.String(), Name: name},
		MaxBytes: maxBytes,
	})
	if err != nil {
		return err
	}
	return consume(&backupObjectReader{
		stream: stream, remaining: maxBytes, limitError: limitError,
	})
}

func (d *grpcDestination) DownloadFiles(
	ctx context.Context, dir string, files []DownloadFile,
) error {
	for _, file := range files {
		if !IsSafeCloudObjectFileName(file.Name) {
			return fmt.Errorf("invalid cloud object name %q", file.Name)
		}
		if file.MaxBytes < 0 {
			return fmt.Errorf(
				"negative size limit for cloud object %q",
				file.Name,
			)
		}
		err := d.receiveObject(
			ctx,
			file.Name,
			file.MaxBytes,
			ErrDownloadTooLarge,
			func(r io.Reader) error {
				return writeBoundedFile(filepath.Join(dir, file.Name), r, file)
			},
		)
		if err != nil {
			return fmt.Errorf("download backup object %q: %w", file.Name, err)
		}
	}
	return nil
}

func (d *grpcDestination) FetchManifestWithOptions(
	ctx context.Context, opts ...ManifestOption,
) (Manifest, error) {
	limit, err := manifestByteLimit(opts)
	if err != nil {
		return Manifest{}, err
	}
	var data []byte
	err = d.receiveObject(ctx, ManifestFileName, limit, ErrManifestTooLarge,
		func(r io.Reader) error {
			data, err = readManifestData(r, opts)
			return err
		},
	)
	if err != nil {
		return Manifest{}, err
	}
	return ParseManifest(data, opts...)
}

func (d *grpcDestination) ListSnapshots(
	ctx context.Context, opts ...ManifestOption,
) ([]SnapshotEntry, error) {
	scan, err := newSnapshotCatalogScan(ctx, nil)
	if err != nil {
		return nil, err
	}
	return d.listSnapshots(ctx, scan, opts)
}

func (d *grpcDestination) ListSnapshotCatalog(
	ctx context.Context, budget SnapshotCatalogScanBudget,
) ([]SnapshotEntry, error) {
	scan, err := newSnapshotCatalogScan(ctx, &budget)
	if err != nil {
		return nil, err
	}
	return d.listSnapshots(ctx, scan, nil)
}

func (d *grpcDestination) listSnapshots(
	ctx context.Context, scan *snapshotCatalogScan, opts []ManifestOption,
) ([]SnapshotEntry, error) {
	token := ""
	seen := make(map[string]struct{})
	for {
		if err := scan.consumePage(); err != nil {
			return scan.result(err)
		}
		page, err := d.client.ListSnapshots(
			ctx,
			&backuprpc.ListSnapshotsRequest{
				Uri: d.uri.String(), PageToken: token, PageSize: backupListPageSize,
			},
		)
		if err != nil {
			return scan.result(err)
		}
		if uint64(
			page.GetDirectObjectCount(),
		)+uint64(
			len(page.GetSnapshotIds()),
		) > backupListPageSize {
			return scan.result(
				errors.New("backup provider exceeded requested page size"),
			)
		}
		for range page.GetDirectObjectCount() {
			if err := scan.consumePrefix(); err != nil {
				return scan.result(err)
			}
		}
		for _, id := range page.GetSnapshotIds() {
			if err := d.addSnapshot(ctx, scan, id, opts); err != nil {
				return scan.result(err)
			}
		}
		next := page.GetNextPageToken()
		if next == "" {
			return scan.result(nil)
		}
		if _, repeated := seen[next]; repeated {
			return scan.result(
				errors.New("backup provider repeated page token"),
			)
		}
		seen[next] = struct{}{}
		token = next
	}
}

func (d *grpcDestination) addSnapshot(
	ctx context.Context, scan *snapshotCatalogScan, id string,
	opts []ManifestOption,
) error {
	if err := scan.consumePrefix(); err != nil {
		return err
	}
	if err := scan.consumeManifest(); err != nil {
		return err
	}
	entry, err := fetchCloudSnapshotEntry(ctx, id,
		func(ctx context.Context, id string) (Manifest, error) {
			// JoinCloudURI preserves query and fragment information as well as
			// keeping the host-derived snapshot ID in the URI path.
			uri, err := url.Parse(JoinCloudURI(d.uri.String(), id))
			if err != nil {
				return Manifest{}, err
			}
			dest := grpcDestination{uri: *uri, client: d.client}
			entryOpts := append([]ManifestOption(nil), opts...)
			entryOpts = append(entryOpts, WithManifestID(id))
			return dest.FetchManifestWithOptions(ctx, entryOpts...)
		},
	)
	if errors.Is(err, ErrCloudSnapshotNotFound) {
		return nil
	}
	if err != nil {
		return scan.addProblem(fmt.Errorf("snapshot %q: %w", id, err))
	}
	return scan.addEntry(entry)
}

func (d *grpcDestination) Delete(ctx context.Context) error {
	if strings.Trim(d.uri.Path, "/") == "" {
		return errors.New(
			"refusing to delete backup objects at the bucket root",
		)
	}
	_, err := d.client.DeleteSnapshot(ctx, &backuprpc.DeleteSnapshotRequest{
		Uri: d.uri.String(),
	})
	return err
}
