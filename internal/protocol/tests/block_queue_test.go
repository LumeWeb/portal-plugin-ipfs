package tests

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/ipld/go-car/v2"
	"go.lumeweb.com/portal-plugin-ipfs/internal"
	"go.lumeweb.com/portal-plugin-ipfs/internal/protocol"
	pc "go.lumeweb.com/portal-plugin-ipfs/internal/protocol/context"
	"go.lumeweb.com/portal-plugin-ipfs/internal/testing/fixtures"
	"go.lumeweb.com/portal/core"

	"github.com/stretchr/testify/require"
	coreTesting "go.lumeweb.com/portal/core/testing"
)

func TestProcessCarIntegration(t *testing.T) {
	// Define test cases
	testCases := []struct {
		name         string
		carFileName  string
		expectedSize int64
		rootCIDs     []string
		expectError  bool
		runNode      bool
	}{
		{
			name:         "Valid CAR file - Big Buck Bunny",
			carFileName:  "cars/bbb.car",
			expectedSize: 515027709,
			rootCIDs:     []string{"QmbvEbKtzaZEtyXMvD5HDnQRpcYkg4hAj9xqNLsi7arTq3"},
			expectError:  false,
		},
		{
			name:         "Valid CAR file - DOCX",
			carFileName:  "cars/docx.car",
			expectedSize: 34976,
			rootCIDs:     []string{"QmNdr9DzL38nQyASPbvSuzkTeX7FSjojyW6EMbs81sC4iv"},
			expectError:  false,
		},
		{
			name:         "Valid CAR file - File Tree",
			carFileName:  "cars/filetree.car",
			expectedSize: 70200,
			rootCIDs:     []string{"QmP68x398CKjjKSYHaqJr9iJdksM6TRTckhtcfw6HANt2F"},
			expectError:  false,
			runNode:      true,
		},
		{
			name:         "Valid CAR file - HAMT Tree",
			carFileName:  "cars/hamttree.car",
			expectedSize: 70252,
			rootCIDs:     []string{"bafybeiafoftayzdd4qsi6keef373dinlrzyibxdqnct64ymvjusovgw2yq"},
			expectError:  false,
		},
		{
			name:         "Invalid CAR file",
			carFileName:  "cars/invalid.car",
			expectedSize: 37,
			rootCIDs:     []string{},
			expectError:  true,
		},
		{
			name:         "Empty CAR file",
			carFileName:  "cars/empty.car",
			expectedSize: 75,
			rootCIDs:     []string{},
			expectError:  true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			coreTesting.RunTestCaseWithDB(t, func(t coreTesting.TB, ctx coreTesting.TestContext) {
				if !tc.runNode {
					err := core.GetProtocol(internal.ProtocolName).(*protocol.Protocol).GetNode().Close()
					require.NoError(t, err)
				}
				// Open the CAR file directly from ipfs-content fixtures
				// Fixtures are produced by `go generate ./...`, which CI runs before tests.
				// Skip when one is absent locally so the suite stays green; CI always
				// generates them and exercises every case in full.
				fixturePath := filepath.Join(fixtures.FixturesDir, tc.carFileName)
				if _, statErr := os.Stat(fixturePath); statErr != nil {
					t.Skipf("fixture %s not generated; run `go generate ./internal/testing/fixtures` (CI runs go generate)", tc.carFileName)
				}

				carFile, err := os.Open(fixturePath)
				require.NoError(t, err)
				defer func(carFile *os.File) {
					err := carFile.Close()
					require.NoError(t, err)
				}(carFile)

				// Verify the file size
				fileInfo, err := carFile.Stat()
				require.NoError(t, err)
				require.Equal(t, tc.expectedSize, fileInfo.Size(), "File size does not match expected size")
				// Get the protocol node once
				proto := core.GetProtocol(internal.ProtocolName).(*protocol.Protocol)
				node := proto.GetNode()

				// Create CAR processor
				processor, err := protocol.NewCARBlockProcessor(carFile)

				// For invalid CAR files, expect processor creation to fail
				if tc.name == "Invalid CAR file" {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)

				// Attribute imported blocks to a real user so block storage places them in
				// that user's space, mirroring how POST and TUS uploads thread the uploading
				// identity before processing.
				userSvc := core.GetService[core.UserService](ctx, core.USER_SERVICE)
				testUser, createErr := userSvc.CreateAccount(context.Background(), "test-car-import@example.com", "testpassword123", false)
				require.NoError(t, createErr)

				// Call the ProcessBlocks function
				processedCIDs, _, _, err := protocol.ProcessBlocks(ctx, pc.UploadUserOption(ctx.GetContext(), testUser.ID), processor, proto.GetBlockstoreFlusher())

				// Assert the error
				if tc.expectError {
					require.Error(t, err)
				} else {
					require.NoError(t, err)

					// Rewind the CAR file
					_, err = carFile.Seek(0, io.SeekStart)
					require.NoError(t, err)

					// Create new block reader
					cr, err := car.NewBlockReader(carFile)
					require.NoError(t, err)

					// Create map for faster lookups
					processedMap := make(map[string]struct{})
					for _, c := range processedCIDs {
						processedMap[c.String()] = struct{}{}
					}

					// Walk through all blocks
					for {
						block, err := cr.Next()
						if err == io.EOF {
							break
						}
						require.NoError(t, err)

						// Verify block is in processed list
						_, exists := processedMap[block.Cid().String()]
						require.True(t, exists, "block %s not found in processed list", block.Cid())

						// Mark block as ready
						err = proto.GetMetadataStore().MarkBlockReady(block.Cid(), true)
						if err != nil {
							require.NoError(t, err)
						}

						// Verify block can be retrieved
						retrieved, err := node.GetBlock(ctx, block.Cid())
						require.NoError(t, err)
						require.Equal(t, block.RawData(), retrieved.RawData(), "retrieved block data doesn't match original")
					}
				}
			},
				GetStandardTestOptions()...,
			)
		})
	}
}

// fakeBlockProcessor feeds a fixed set of blocks to ProcessBlocks so an invalid-CID
// path can be exercised end-to-end without CAR fixtures. It mirrors the
// BlockProcessor contract (Next until EOF, Done records processed CIDs, Roots).
type fakeBlockProcessor struct {
	mu     sync.Mutex
	blocks []blocks.Block
	roots  []cid.Cid
	idx    int
	done   []cid.Cid
}

func (f *fakeBlockProcessor) Next() (blocks.Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.idx >= len(f.blocks) {
		return nil, io.EOF
	}
	b := f.blocks[f.idx]
	f.idx++
	return b, nil
}

func (f *fakeBlockProcessor) Roots() []cid.Cid { return f.roots }

func (f *fakeBlockProcessor) Done(c cid.Cid) {
	f.mu.Lock()
	f.done = append(f.done, c)
	f.mu.Unlock()
}

func (f *fakeBlockProcessor) GetDoneCIDs() []cid.Cid {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]cid.Cid(nil), f.done...)
}

func (f *fakeBlockProcessor) Release() {}

// blockWithCID pairs arbitrary data with an arbitrary CID so a test can build a
// block whose declared CID does not match its bytes.
func blockWithCID(data []byte, c cid.Cid) blocks.Block {
	b, err := blocks.NewBlockWithCid(data, c)
	if err != nil {
		panic(err)
	}
	return b
}

// rawSHA256CID derives the raw sha256 CID for data.
func rawSHA256CID(data []byte) cid.Cid {
	c, err := cid.NewPrefixV1(cid.Raw, 0x12).Sum(data)
	if err != nil {
		panic(err)
	}
	return c
}

// TestProcessBlocks_SurfacesInvalidAndExcludesFromDone verifies that when a block
// fails CID verification mid-upload, ProcessBlocks reports it in the invalid set
// and excludes it from the processed CID set, so an incomplete DAG can never be
// promoted to a pin.
func TestProcessBlocks_SurfacesInvalidAndExcludesFromDone(t *testing.T) {
	coreTesting.RunTestCaseWithDB(t, func(t coreTesting.TB, ctx coreTesting.TestContext) {
		proto := core.GetProtocol(internal.ProtocolName).(*protocol.Protocol)

		userSvc := core.GetService[core.UserService](ctx, core.USER_SERVICE)
		testUser, err := userSvc.CreateAccount(context.Background(), "test-invalid-block@example.com", "testpassword123", false)
		require.NoError(t, err)

		validData := []byte("valid-block-payload")
		validBlk := blockWithCID(validData, rawSHA256CID(validData))

		corruptData := []byte("corrupt-payload")
		invalidBlk := blockWithCID(corruptData, rawSHA256CID([]byte("some-other-data")))

		proc := &fakeBlockProcessor{
			blocks: []blocks.Block{validBlk, invalidBlk},
			roots:  []cid.Cid{validBlk.Cid()},
		}

		allCIDs, rootCIDs, invalid, err := protocol.ProcessBlocks(
			ctx, pc.UploadUserOption(ctx.GetContext(), testUser.ID), proc, proto.GetBlockstoreFlusher(),
		)
		require.NoError(t, err)

		require.Len(t, invalid, 1)
		require.True(t, invalid[0].Equals(invalidBlk.Cid()))

		processed := make(map[string]struct{}, len(allCIDs))
		for _, c := range allCIDs {
			processed[c.String()] = struct{}{}
		}
		require.NotContains(t, processed, invalidBlk.Cid().String())
		require.Contains(t, processed, validBlk.Cid().String())

		require.Len(t, rootCIDs, 1)
		require.True(t, rootCIDs[0].Equals(validBlk.Cid()))
	}, GetStandardTestOptions()...)
}
