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

package ogmios

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/immutable"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// gouroborosBlock decodes a block that gouroboros ships as hex in its module.
func gouroborosBlock(t *testing.T, name string, eraID uint) gledger.Block {
	t.Helper()
	out, err := exec.CommandContext(
		t.Context(),
		"go", "list", "-m", "-f", "{{.Dir}}",
		"github.com/blinklabs-io/gouroboros",
	).Output()
	require.NoError(t, err)
	text, err := os.ReadFile(filepath.Join(strings.TrimSpace(string(out)), name))
	require.NoError(t, err)
	raw, err := hex.DecodeString(strings.TrimSpace(string(text)))
	require.NoError(t, err)
	block, err := gledger.NewBlockFromCbor(eraID, raw)
	require.NoError(t, err)
	return block
}

// byronPreprodBlock returns the index-th block of the preprod chain's first
// chunk: the genesis epoch boundary block, then Byron main blocks.
func byronPreprodBlock(t *testing.T, index int) gledger.Block {
	t.Helper()
	imm, err := immutable.New("../../database/immutable/testdata_byron")
	require.NoError(t, err)
	blocks, err := imm.BlocksInChunk(0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = blocks.Close() })
	for i := 0; ; i++ {
		blk, err := blocks.Next()
		require.NoError(t, err)
		require.NotNil(t, blk)
		if i != index {
			continue
		}
		decoded, err := gledger.NewBlockFromCbor(blk.Type, blk.Cbor)
		require.NoError(t, err)
		return decoded
	}
}

// assertEncodedBlock checks the exact JSON of everything but the transactions,
// which must be the encoding of each block transaction in block order.
func assertEncodedBlock(t *testing.T, block gledger.Block, expected string) {
	t.Helper()
	encoded, err := encodeBlock(block, byron.ByronSlotsPerEpoch)
	require.NoError(t, err)
	txs, ok := encoded["transactions"]
	// Every block but a Byron epoch boundary carries its transactions, even
	// when there are none.
	require.Equal(
		t, encoded["type"] != "ebb", ok, "the transactions key of the block",
	)
	if ok {
		delete(encoded, "transactions")
		var want []any
		for _, tx := range block.Transactions() {
			enc, err := encodeTransaction(tx)
			require.NoError(t, err)
			want = append(want, enc)
		}
		if want == nil {
			want = []any{}
		}
		assertJSON(t, blockTxsJSON(t, want), txs)
	}
	assertJSON(t, expected, encoded)
}

func blockTxsJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	return string(raw)
}

func TestEncodeBlockMatchesOgmios(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		block    func(t *testing.T) gledger.Block
		expected string
	}{
		{
			name: "byron epoch boundary",
			block: func(t *testing.T) gledger.Block {
				return byronPreprodBlock(t, 0)
			},
			expected: `
				{
				  "ancestor": "d4b8de7a11d929a323373cbab6c1a9bdc931beffff11db111cf9d57356ee1937",
				  "era": "byron",
				  "height": 0,
				  "id": "9ad7ff320c9cf74e0f5ee78d22a85ce42bb0a487d0506bf60cfb5a91ea4497d2",
				  "type": "ebb"
				}`,
		},
		{
			name: "byron main block",
			block: func(t *testing.T) gledger.Block {
				return byronPreprodBlock(t, 1)
			},
			expected: `
				{
				  "ancestor": "9ad7ff320c9cf74e0f5ee78d22a85ce42bb0a487d0506bf60cfb5a91ea4497d2",
				  "delegate": {
				    "verificationKey": "8ef320c2df6654a6188c45e9c639c0a686bf5a865295587d399dfeb05fe74ab67961a696b268c8bcec9372bc73aa9b1365ec007b3dfa0539eac00d154a31518c"
				  },
				  "era": "byron",
				  "height": 1,
				  "id": "1d031daf47281f69cd95ab929c269fd26b1434a56a5bbbd65b7afe85ef96b233",
				  "issuer": {
				    "verificationKey": "3fb2637923c78dec4d5b932c09ac92ad445aa95da00a05edb447b40a07c59d5645187692f40e31114ad0f375532cf8e4f875740e2d7d0e343e0e14b533a31fec"
				  },
				  "operationalCertificates": [],
				  "protocol": {
				    "id": 1,
				    "software": {
				      "appName": "cardano-sl",
				      "number": 1
				    },
				    "version": {
				      "major": 0,
				      "minor": 0,
				      "patch": 0
				    }
				  },
				  "size": {
				    "bytes": 623
				  },
				  "slot": 2,
				  "type": "bft"
				}`,
		},
		{
			name: "byron main block with update proposal and votes",
			block: func(t *testing.T) gledger.Block {
				return byronPreprodBlock(t, 2)
			},
			expected: `
				{
				  "ancestor": "1d031daf47281f69cd95ab929c269fd26b1434a56a5bbbd65b7afe85ef96b233",
				  "delegate": {
				    "verificationKey": "8b0960d234bda67d52432c5d1a26aca2bfb5b9a09f966d9592a7bf0c728a1ecd840eac5c3fe8a7edda024a7403b6d37705990828b3548332a3f850221c2098bf"
				  },
				  "era": "byron",
				  "height": 2,
				  "id": "9972ffaee13b4afcf1a133434161ce25e8ecaf34b7a76e06b0c642125cf911a9",
				  "issuer": {
				    "verificationKey": "505b237a1cb140020cc442f6e51c6a0f48ad3344427735a9ad5b755bece8a4ce5bed4f6bbbd00caffcdff6502359a16534ea5182badbcfbaf9b516edf305264a"
				  },
				  "operationalCertificates": [],
				  "protocol": {
				    "id": 1,
				    "software": {
				      "appName": "cardano-sl",
				      "number": 1
				    },
				    "update": {
				      "proposal": {
				        "metadata": {
				          "linux": "0fd923ca5e7218c4ba3c3801c26a617ecdbfdaebb9c76ce2eca166e7855efbb8"
				        },
				        "parameters": {},
				        "software": {
				          "appName": "cardano-sl",
				          "number": 1
				        },
				        "version": {
				          "major": 1,
				          "minor": 0,
				          "patch": 0
				        }
				      },
				      "votes": [
				        {
				          "proposal": {
				            "id": "561a907d9d313c7a3b769db775eb9f2a00af344952d8ae906a5f4e363d6ed3e2"
				          },
				          "voter": {
				            "verificationKey": "8ef320c2df6654a6188c45e9c639c0a686bf5a865295587d399dfeb05fe74ab67961a696b268c8bcec9372bc73aa9b1365ec007b3dfa0539eac00d154a31518c"
				          }
				        },
				        {
				          "proposal": {
				            "id": "561a907d9d313c7a3b769db775eb9f2a00af344952d8ae906a5f4e363d6ed3e2"
				          },
				          "voter": {
				            "verificationKey": "8b0960d234bda67d52432c5d1a26aca2bfb5b9a09f966d9592a7bf0c728a1ecd840eac5c3fe8a7edda024a7403b6d37705990828b3548332a3f850221c2098bf"
				          }
				        },
				        {
				          "proposal": {
				            "id": "561a907d9d313c7a3b769db775eb9f2a00af344952d8ae906a5f4e363d6ed3e2"
				          },
				          "voter": {
				            "verificationKey": "d4dd69a41071bc2dc8e64a97f4bd6379524ce0c2b665728043a067e34d3e218af89a1e334d87220ac4c94f2bd8f0828804111c4f71985ba665698cbb5db63992"
				          }
				        },
				        {
				          "proposal": {
				            "id": "561a907d9d313c7a3b769db775eb9f2a00af344952d8ae906a5f4e363d6ed3e2"
				          },
				          "voter": {
				            "verificationKey": "618b625df30de53895ff29e7a3770dca56c2ff066d4aa05a6971905deecef6dbb7dd10ea1f9175e5293eadec97bf16b167af379a7b3ed4af032cd07b99ecc1ea"
				          }
				        },
				        {
				          "proposal": {
				            "id": "561a907d9d313c7a3b769db775eb9f2a00af344952d8ae906a5f4e363d6ed3e2"
				          },
				          "voter": {
				            "verificationKey": "9aae625d4d15bcb3733d420e064f1cd338f386e0af049fcd42b455a69d28ad366483d177ba2b801b4136e0d6662e5e9e0a24f2c80a0e78d4c235b4c08f201f4c"
				          }
				        },
				        {
				          "proposal": {
				            "id": "561a907d9d313c7a3b769db775eb9f2a00af344952d8ae906a5f4e363d6ed3e2"
				          },
				          "voter": {
				            "verificationKey": "d1a8de6caa8fd9b175c59862ecdd5abcd0477b84b82a0e52faecc6b3c85100a475216ffb64ea74537021405bb328b0f706e4aad7157795e316781cca120dac96"
				          }
				        },
				        {
				          "proposal": {
				            "id": "561a907d9d313c7a3b769db775eb9f2a00af344952d8ae906a5f4e363d6ed3e2"
				          },
				          "voter": {
				            "verificationKey": "942bb3aaab0f6442b906b65ba6ddbf7969caa662d90968926211a3d56532f11d8e8cb4adc3f5034fbc6257fa5b1086689dc7d024df7226aa501fc28eba2d1f63"
				          }
				        }
				      ]
				    },
				    "version": {
				      "major": 0,
				      "minor": 0,
				      "patch": 0
				    }
				  },
				  "size": {
				    "bytes": 2111
				  },
				  "slot": 2163,
				  "type": "bft"
				}`,
		},
		{
			name: "byron mainnet block with transactions",
			block: func(t *testing.T) gledger.Block {
				return gouroborosBlock(t, "internal/testdata/byron_block.hex", gledger.BlockTypeByronMain)
			},
			expected: `
				{
				  "ancestor": "25df38df102b89ec25a432a2972993d2fa8cc1f597a73e6260b2f07e79501eb0",
				  "delegate": {
				    "verificationKey": "61261a95b7613ee6bf2067dad77b70349729b0c50d57bc1cf30de0db4a1e73a885d0054af7c23fc6c37919dba41c602a57e2d0f9329a7954b867338d6fb2c945"
				  },
				  "era": "byron",
				  "height": 4468973,
				  "id": "1451a0dbf16cfeddf4991a838961df1b08a68f43a19c0eb3b36cc4029c77a2d8",
				  "issuer": {
				    "verificationKey": "1bc97a2fe02c297880ce8ecfd997fe4c1ec09ee10feeee9f686760166b05281d6283468ffd93becb0c956ccddd642df9b1244c915911185fa49355f6f22bfab9"
				  },
				  "operationalCertificates": [],
				  "protocol": {
				    "id": 764824073,
				    "software": {
				      "appName": "cardano-sl",
				      "number": 1
				    },
				    "version": {
				      "major": 1,
				      "minor": 0,
				      "patch": 0
				    }
				  },
				  "size": {
				    "bytes": 1823
				  },
				  "slot": 4471207,
				  "type": "bft"
				}`,
		},
		{
			name: "shelley",
			block: func(t *testing.T) gledger.Block {
				return gouroborosBlock(t, "internal/testdata/shelley_block.hex", gledger.BlockTypeShelley)
			},
			expected: `
				{
				  "ancestor": "bc4766a289bb5d8ec86647a0aeed5dc3521f43db7a72abef3eed1debbfa9412f",
				  "era": "shelley",
				  "height": 5065327,
				  "id": "2308cdd4c0bf8b8bf92523bdd1dd31640c0f42ff079d985fcc07c36cbf915c2b",
				  "issuer": {
				    "leaderValue": {
				      "output": "0009fa6d8e070a89d1ce903f49868682ff8dec52a0756ef60cb99226b36ab781fa8e0fa296b286b964d9cac56517071501716b752dc11636a5f9b8c29193012d",
				      "proof": "5a32d1a3ce3a8a89f17c73aedbab2c299a52f90fd78adf78fe6b5ac8cfded66ebd6d2fb238a770b6d0f022954f59855138c8ec47dc1021b8b69dabf26592076ffd612d04bfbc8fbcfdaade7d7eda670f"
				    },
				    "operationalCertificate": {
				      "count": 0,
				      "kes": {
				        "period": 97,
				        "verificationKey": "1ee99223a40caf33ca63758235af29c1d53066a423249f5690c8f9e664924dcf"
				      },
				      "sigma": "4e4b58717c4f894e34c41d5b3d68de6676f78d9a5d719a077e282974cb136bcc6287d3fbf76e175a76edce3eb934afcf7005f5a7cc9204adf14fa9d01c123a09"
				    },
				    "verificationKey": "ddba672a2abc65da47537df8f190ba376512bc0283e731e3934b52f1a0abc1a5",
				    "vrfVerificationKey": "6abad5392188997c5e14b9f6e581129ec141cec17d1d2f0cfc1e9192d464716e"
				  },
				  "nonce": {
				    "output": "df9856406b92387c9b138ef24a58d8c48a37bf5be8721eaec4702ca98df48edd2678f0a8c722982d354582b5da65d849f72077c880778982f71de60536c3ed4a",
				    "proof": "edc5d9f0ea6965edf729548ff7cba2cea82425ceb4e42d1074a726cc9812eb5fcabb4aefa7f049bcc5209edbbe18763a080eb1a0bdfd8fb933a1763813dd3314c229847a880116bee73c97e24130f105"
				  },
				  "protocol": {
				    "version": {
				      "major": 2,
				      "minor": 0
				    }
				  },
				  "size": {
				    "bytes": 2201
				  },
				  "slot": 16156972,
				  "type": "praos"
				}`,
		},
		{
			name: "allegra",
			block: func(t *testing.T) gledger.Block {
				return gouroborosBlock(t, "internal/testdata/allegra_block.hex", gledger.BlockTypeAllegra)
			},
			expected: `
				{
				  "ancestor": "6c75ffd5efb79a234d49e9e279be21f7f9b73a5b9db6cd5271f5db00bb8cc108",
				  "era": "allegra",
				  "height": 5406740,
				  "id": "8115134ab013f6a5fd88fd2a10825177a2eedcde31cb2f1f35e492df469cf9a8",
				  "issuer": {
				    "leaderValue": {
				      "output": "00048a1dfc14dfb36fe05a78fd7d4b15f91ca0c05b79977170ee616147e8d113e42fca6b97816ccb93af5339255d3beb04d2b7767d80e31306018e06bbe406cd",
				      "proof": "7c6e72d25832f5a30052f1a48fc188624d8b501a2b4178169b59999edfb14b9e50fed1ed8b76ef90d489a9ad4ba6afca79e0c8717e336fc0c3e5e29ddecbed3cb067d74868abc24763be13d1d7d9a70f"
				    },
				    "operationalCertificate": {
				      "count": 1,
				      "kes": {
				        "period": 174,
				        "verificationKey": "d259e09394ecabd3e7de126b4da365afcd556185807ab41db1189781b617490f"
				      },
				      "sigma": "81a2a058d9d036e3e243e0a1b9f989796de96258f6308ecfef8708770f7ac2e746fee8583d962f1a7f2a161ada1daf627340ceb88d32d957990992afbc7d2708"
				    },
				    "verificationKey": "e35049a00c155dc46c09d1c2838cda7b8b2bc68f5134fd4be528fc388363d436",
				    "vrfVerificationKey": "0ca8bfb99d223616e305f5839cff11a9c6dc637d2d9a3cda6531be1a842259a7"
				  },
				  "nonce": {
				    "output": "bf1d6983a8e3fd881f8ae17fa168957e9fdc1d0d26acc13b2afdf3ff4f212f16f4be0bbf3a6ab4c1ffaff62e8ff4ac76ae3cccb845a73b4460617aa9bc4e4c55",
				    "proof": "aae23d05e6e52e9241ce52db8f1274a4cbbff19f1d9f854cc072701bb8c640f6fa25ef8132e2e721380051a7ee0cdb91fe9b9cbd30f28f278964462150c328984a88f4a2d3775518b9d106d914845808"
				  },
				  "protocol": {
				    "version": {
				      "major": 4,
				      "minor": 0
				    }
				  },
				  "size": {
				    "bytes": 5350
				  },
				  "slot": 23068573,
				  "type": "praos"
				}`,
		},
		{
			name: "mary",
			block: func(t *testing.T) gledger.Block {
				return gouroborosBlock(t, "internal/testdata/mary_block.hex", gledger.BlockTypeMary)
			},
			expected: `
				{
				  "ancestor": "84d910a9b03102f4d5d1cfa175595e0671fa16f9018ff1679750efc3d056e959",
				  "era": "mary",
				  "height": 6236051,
				  "id": "d36ab36f451e9fcbd4247daef45ce5be9a4b918fce5ee97a63b8aeac606fca03",
				  "issuer": {
				    "leaderValue": {
				      "output": "0006ce96fc4c0171d0478eca955a4fba452f93b2c09ffb85fbe78d5f2a40f017bdddd2dec6f11620aa54736226ff7731719ffdab4f0657ef777115559d375df2",
				      "proof": "c78ceafa9c9cbad538c13219807f2b9867672bbcc665268813025e6cbad72da40288bc4a7e96e29fa441827f801c6f804b121d6f3a99f7b660c2fe44f0ee1d402228ace7a5cfc5362d4de38b52498a0b"
				    },
				    "operationalCertificate": {
				      "count": 5,
				      "kes": {
				        "period": 267,
				        "verificationKey": "10f60a7519103220ab76085ca89609e229c60a39f200341675ac97c887287d64"
				      },
				      "sigma": "30e52646ec81ad60fc8cd7cf1813604dce4d7d9995621a2f5f7ffb82b1f1d2a8c21b18f0e732ac5da76790d2ac5a4da592da4d77708aec67868013e15673ab0b"
				    },
				    "verificationKey": "f62edd10f9c922efcc58d7a7e939fc0493c006fff17d1d5789d314d7a4353072",
				    "vrfVerificationKey": "ac6051aab9b68f68871774b599e697a400a98336a23075db99262f1d5e28d17a"
				  },
				  "nonce": {
				    "output": "381bc4e03e170f96f0a0d5ff40a5c4544fed7f44d5da0970e5efe7ac6686e74faf7c655349ceab6b2306d5af201d7943e7dd026ca8e8c4d32bd7953566d29f8f",
				    "proof": "69cf8f936bb4eb58d67a70e9bdfd45cf8f9d85e0dc836347046217a43ea6c79ee10856ad39163490e30033ed57c847024365c85713319c7d1d18e21234d6271615930d4963f42fd280caa450e6d83d0b"
				  },
				  "protocol": {
				    "version": {
				      "major": 5,
				      "minor": 0
				    }
				  },
				  "size": {
				    "bytes": 4114
				  },
				  "slot": 39916670,
				  "type": "praos"
				}`,
		},
		{
			name: "alonzo",
			block: func(t *testing.T) gledger.Block {
				return gouroborosBlock(t, "internal/testdata/alonzo_block.hex", gledger.BlockTypeAlonzo)
			},
			expected: `
				{
				  "ancestor": "f289b983294053fa79e182cc464608c8b0839501aa7f60ead08992446b74ff5a",
				  "era": "alonzo",
				  "height": 7791695,
				  "id": "1d7974cb01cc9e3fbe9dd7594795a36b21cb1deb2f1b70a0625332c91bd7e5a7",
				  "issuer": {
				    "leaderValue": {
				      "output": "000065f35d36a8af91cf946b6343b895e7ba1e2ab16fcf5626662ff87ba2bb59f815299db1c4365d03d1b004a0379c154d16e2ddf062b127b0c9a01679674a50",
				      "proof": "cf97a889d4a9e49e6c0336f1afd076b2ad3a2f24a094a62da33d11eeb4a13e7e549afcef1357dddf9fea024cc68bd93857397aee46df40d203c4082ce34a50582852923308652bd69430f3e0ba7a060a"
				    },
				    "operationalCertificate": {
				      "count": 1,
				      "kes": {
				        "period": 547,
				        "verificationKey": "4d87ad159b4d15510164ee138e6949f96ec33b3b8fb19194f19eca852c2764a9"
				      },
				      "sigma": "4989cb6f6908f43c0d2939ddfb8b8cb0514b4ade1a741c86acdb8774b53252b7626d780dc08d586f5fc6ff06649e41b835a07d7b8761518584e3f80ed2bec809"
				    },
				    "verificationKey": "54a08fb24331f75a0ef1ed4918bdea3f6cc7a943f620f2dfd6fddde7a7b3386e",
				    "vrfVerificationKey": "6d1b4ca9f3e109ac01bba976867c85e50e521df6e44610a7ef63167184adf43b"
				  },
				  "nonce": {
				    "output": "41623ec7ed8f02d3fc41494333a1a2e2d920d4ab1052cb43fec4da1c2b0feb95e3eaa96f114ffeb5e0b0ed45dadf5000db0f8b6c56e006a6d9f672f5612ab534",
				    "proof": "d0a37a9510d9aaaa2d98dafac2baf544f4d7dfef4982167c7375c9a0279e740a2536f9296d69b848e60578950b52d4062f14c5b79367c4add4cb8ff40d285d01bfe7635bf551a43e545097178d7ac10b"
				  },
				  "protocol": {
				    "version": {
				      "major": 7,
				      "minor": 2
				    }
				  },
				  "size": {
				    "bytes": 7252
				  },
				  "slot": 72316767,
				  "type": "praos"
				}`,
		},
		{
			name: "babbage",
			block: func(t *testing.T) gledger.Block {
				return gouroborosBlock(t, "internal/testdata/babbage_block.hex", gledger.BlockTypeBabbage)
			},
			expected: `
				{
				  "ancestor": "62304d8672d2f7cede894d32f48e8ae06b589d58bccdbec5a042e97f89e1e890",
				  "era": "babbage",
				  "height": 7981223,
				  "id": "db19fcfaba30607e363113b0a13616e6a9da5aa48b86ec2c033786f0a2e13f7d",
				  "issuer": {
				    "leaderValue": {
				      "output": "83bbe54c131e0154efc7861611d29331d56ce588cab57c76507cc5e5aeba4241583161a2ec4fd5c99b9316e01941dee01cf0bbcf5bf018fdfc1433dcbdc734aa",
				      "proof": "85fbb0c776a83c54e840c42942beddeb22674c193dd942c50ad1ea64acf5480096a68085722273413d98ceff0e1b5bba13db0a34227042e8b5bac6a4903931df25d889632bc5d949c94f4e7fa6d4a20d"
				    },
				    "operationalCertificate": {
				      "count": 8,
				      "kes": {
				        "period": 542,
				        "verificationKey": "01e39b5d1da225105cabeb15a076a5040229639d802cc2ca2de267b2c28f7150"
				      },
				      "sigma": "596a50ae6e40675f7c25b3fa48bbd410c75825326f25a72fb3549c83ef4e20a0940ff826076edd47b0191570e74028bcf2753aba674f953f718b7e239389cb0d"
				    },
				    "verificationKey": "c28264eedc90b7bc299b6c8ff675e583327f7ad5e00bcb95c525c093e68436ad",
				    "vrfVerificationKey": "9a117213fbb51458275c9d9316780057ca9f8ea4004452a26c55201d94ce2137"
				  },
				  "protocol": {
				    "version": {
				      "major": 7,
				      "minor": 0
				    }
				  },
				  "size": {
				    "bytes": 17083
				  },
				  "slot": 76204984,
				  "type": "praos"
				}`,
		},
		{
			name: "conway",
			block: func(t *testing.T) gledger.Block {
				return gouroborosBlock(t, "internal/testdata/conway_block.hex", gledger.BlockTypeConway)
			},
			expected: `
				{
				  "ancestor": "ff51732269af51a2efaa2a7ad4a2ff5647af5629013a446511249e837be617a0",
				  "era": "conway",
				  "height": 12069665,
				  "id": "27807a70215e3e018eec9be8c619c692e06a78ebcb63daf90d7abe823f3bbf47",
				  "issuer": {
				    "leaderValue": {
				      "output": "b7e53621a22d79026e0c21f4569019713997d7f3fcaaafdea9099949ca9ada905102e166a79ae5c1b5b5e25807c08131b4b88f241a2953e7379a09f1d1e7c720",
				      "proof": "d6bf53d7374e4e8af248156c381102be6d928af050d914f27dd47fa3333b055cc500abed018ddd680836f1cbac8b4ea2690ce2ec8d597e096a210a9335a97e3c1bf93b03166b2657dd79d8754cbf320a"
				    },
				    "operationalCertificate": {
				      "count": 24,
				      "kes": {
				        "period": 1224,
				        "verificationKey": "cb7a64398b69f2ff3f17fccd154ccf079557ac15d7e57a7ef58ad9bbe87bcead"
				      },
				      "sigma": "1830540aa911227376268a31cfd6e37c891fe7fe0a869005cf0d82f3075b57f838e10c0f8be162308b24efb6487ca74ba714adf1e39f22db25f761cb7726a60e"
				    },
				    "verificationKey": "dbdce19c856881a7179d61666204368a13e282b0f473b6dee7a79c44e47a11c6",
				    "vrfVerificationKey": "113752032b1036bd7ab48b47302a723bf7238bbc08e798f56d1bb9a205679929"
				  },
				  "protocol": {
				    "version": {
				      "major": 10,
				      "minor": 2
				    }
				  },
				  "size": {
				    "bytes": 6826
				  },
				  "slot": 159835207,
				  "type": "praos"
				}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assertEncodedBlock(t, tc.block(t), tc.expected)
		})
	}
}

// The Dijkstra fixture is built by the shared mock library: gouroboros ships no
// Dijkstra block it can decode.
func TestEncodeBlockDijkstraWithoutTransactions(t *testing.T) {
	t.Parallel()
	block, err := fixtures.NewDijkstraBlockBuilder().
		WithBlockNumber(7).
		WithSlot(99).
		Build()
	require.NoError(t, err)
	assertEncodedBlock(t, block, `
	{
	  "ancestor": "genesis",
	  "era": "dijkstra",
	  "height": 7,
	  "id": "31561201e301dc48e0ea2a4630a4125f521cd1d6e3d88bfc8e6ff5e2768affd6",
	  "issuer": {
	    "leaderValue": {
	      "output": "00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
	      "proof": "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
	    },
	    "operationalCertificate": {
	      "count": 0,
	      "kes": {
	        "period": 0,
	        "verificationKey": "0000000000000000000000000000000000000000000000000000000000000000"
	      },
	      "sigma": "00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
	    },
	    "verificationKey": "0000000000000000000000000000000000000000000000000000000000000000",
	    "vrfVerificationKey": "0000000000000000000000000000000000000000000000000000000000000000"
	  },
	  "protocol": {
	    "version": {
	      "major": 12
	    },
	    "softwareTag": 0
	  },
	  "leios": {
	    "blockBodyContainsLeiosCert": false
	  },
	  "size": {
	    "bytes": 4
	  },
	  "slot": 99,
	  "type": "praos"
	}`)
}

// TestEncodeBlockDijkstraLeiosHeader checks that a Leios header's second
// protocol version number is written as the producer's software tag, and that
// its Leios fields follow under "leios".
func TestEncodeBlockDijkstraLeiosHeader(t *testing.T) {
	t.Parallel()
	announced := lcommon.Blake2b256Hash([]byte("endorser block"))
	block, err := fixtures.NewDijkstraBlockBuilder().
		WithProtocolVersion(babbage.BabbageProtoVersion{Major: 12, Minor: 786704}).
		WithLeiosCertificate(&dijkstra.DijkstraLeiosCertificate{
			Signers:             []byte{0x01},
			AggregatedSignature: make([]byte, 48),
		}).
		WithEbAnnouncement(announced, 40000).
		Build()
	require.NoError(t, err)
	encoded, err := encodeBlock(block, byron.ByronSlotsPerEpoch)
	require.NoError(t, err)
	assertJSON(t, `{
	  "version": {"major": 12},
	  "softwareTag": 786704
	}`, encoded["protocol"])
	assertJSON(t, `{
	  "blockBodyContainsLeiosCert": true,
	  "ebReferencesAnnouncement": {
	    "hash": "`+announced.String()+`",
	    "size": {"bytes": 40000}
	  }
	}`, encoded["leios"])
}

// TestEncodeBlockDijkstraHeaderWithoutLeiosFields checks that a Dijkstra
// header without the Leios fields keeps the Babbage form: a minor version and
// no software tag or "leios".
func TestEncodeBlockDijkstraHeaderWithoutLeiosFields(t *testing.T) {
	t.Parallel()
	block, err := fixtures.NewDijkstraBlockBuilder().
		WithProtocolVersion(babbage.BabbageProtoVersion{Major: 12, Minor: 3}).
		Build()
	require.NoError(t, err)
	block.BlockHeader.LeiosHeaderExtension = nil
	encoded, err := encodeBlock(block, byron.ByronSlotsPerEpoch)
	require.NoError(t, err)
	assertJSON(t, `{"version": {"major": 12, "minor": 3}}`, encoded["protocol"])
	require.NotContains(t, encoded, "leios")
}

func TestEncodeBlockEncodesDijkstraTransactions(t *testing.T) {
	t.Parallel()
	tx := consensusGenTx(t, "GenTx_Dijkstra", dijkstra.EraIdDijkstra)
	dtx, ok := tx.(*dijkstra.DijkstraTransaction)
	require.True(t, ok)
	block, err := fixtures.NewDijkstraBlockBuilder().
		WithTransactions(*dtx).
		Build()
	require.NoError(t, err)
	encoded, err := encodeBlock(block, byron.ByronSlotsPerEpoch)
	require.NoError(t, err)
	assertJSON(t, `[{
	  "id": "3da9a3b38dce0e87ca4a88f3328caac7a970cf9ac40424cde2b675768d11f11b",
	  "spends": "inputs",
	  "inputs": [],
	  "fee": {"ada": {"lovelace": 0}},
	  "signatories": []
	}]`, encoded["transactions"])
}

func TestEncodeBlockRejectsNil(t *testing.T) {
	t.Parallel()
	_, err := encodeBlock(nil, byron.ByronSlotsPerEpoch)
	require.Error(t, err)
	var typedNil *conway.ConwayBlock
	_, err = encodeBlock(typedNil, byron.ByronSlotsPerEpoch)
	require.Error(t, err)
}

func TestEncodeAncestorIsGenesisWithoutPreviousHash(t *testing.T) {
	t.Parallel()
	require.Equal(t, "genesis", encodeAncestor(lcommon.Blake2b256{}))
	require.Equal(
		t,
		strings.Repeat("01", 32),
		encodeAncestor(lcommon.Blake2b256{
			1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
			1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
		}),
	)
}

// A block implementation that is not a pointer must be refused, not panic on
// the nil check.
type valueBlock struct{ gledger.Block }

func TestEncodeBlockRefusesAnUnsupportedBlockImplementation(t *testing.T) {
	t.Parallel()
	_, err := encodeBlock(valueBlock{}, byron.ByronSlotsPerEpoch)
	require.Error(t, err)
}
