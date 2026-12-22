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

package migrations

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChecksumIncludesPhaseBoundaries(t *testing.T) {
	base := Migration{
		Version:          1,
		Name:             "v1alpha1",
		BackfillRevision: "none",
		SQL: map[string]SQL{
			"sqlite": {
				Expand:   []string{"one", "two"},
				Contract: []string{"three"},
			},
		},
	}
	moved := base
	moved.SQL = map[string]SQL{
		"sqlite": {Expand: []string{"one"}, Contract: []string{"two", "three"}},
	}
	if base.checksum() == moved.checksum() {
		t.Fatal("moving SQL between migration phases must change checksum")
	}
}

func requirePinnedMigrationVersions(
	t *testing.T,
	dialect string,
	registered map[int64]struct{},
	pinned map[int64]string,
	registryLength int,
) {
	t.Helper()
	require.Len(
		t,
		pinned,
		registryLength,
		"pinned %s checksums cover versions not in the registry",
		dialect,
	)
	for version := range pinned {
		_, ok := registered[version]
		require.True(
			t,
			ok,
			"pinned %s checksum for unknown version "+strconv.FormatInt(version, 10),
			dialect,
		)
	}
}

func TestPinnedMigrationVersionsAcceptStableIDs(t *testing.T) {
	t.Parallel()
	version := StableVersion("pinned_stable_migration")
	registered := map[int64]struct{}{version: {}}
	pinned := map[int64]string{version: "checksum"}
	require.Greater(t, version, int64(len(registered)))
	requirePinnedMigrationVersions(t, "test", registered, pinned, len(registered))
}

// releasedMigrationChecksums pins the checksum every shipped migration version
// produces on each dialect. The runner compares a database's recorded checksum
// against the registry's and refuses to start on a mismatch (ErrChecksumDrift),
// so editing the SQL of a version that already exists in the field bricks every
// node that ran it until a resync.
//
// A new migration adds its own row in the same change that adds the migration.
// An existing row is never edited: a statement that must change gets a new
// version instead. The checksum covers the dialect-translated statements, and
// translation reads the schema as a whole, so an unrelated later migration that
// perturbs an earlier version's rendering shows up here too.
var releasedMigrationChecksums = map[string]map[int64]string{
	"sqlite": {
		1:                   "05bf00417fe33753f0fae9400ee2f203e4df53f29e630a8c51eed2e0857a6d85",
		2:                   "5412f9074b168bb800a9991c101cebd11741ffe50743736c173adcdca4bfb6ad",
		3:                   "e7bc6798c8e758fb510ea1eff98bcdd65f66319f497953692e1bfb554712aa53",
		4:                   "ea8c40a9078ea3b9af5d7a341c07e2a4169738f6b50739b02226dcadd7179b90",
		5:                   "cf9ed62310cc26450d2e3b611b2deb076268c745204d420a8cf85bbbe1bfa8f1",
		6:                   "16540b51745645a9afab75a9eb6fe0a50f032849138c9c72e96e73d3fa93a36e",
		7:                   "540d8b058cc01fd69756512a866f0abe9d4b7a302c095b32abdd09653f7a32cc",
		8:                   "be9867f6098ce919100c9f3af6b560b51609e48371edaf483f913d30a091a8b7",
		9:                   "c95939ee7ee3f520d06588c2aef5199ca0ecf9f7bb023c2d3b5b913f19830fcd",
		10:                  "f557fb538e04bbc8281ceffec9d25e9277710b088557b30746622b7a6912674f",
		11:                  "ee1ccd79d0bae126e48b6118d5dea236279afb40f388d245f7cadaf991a86310",
		12:                  "22ee9eef21de063843e9a79d71f91a9ca553415c20e0b1d626b0fa9c6bfcd44d",
		13:                  "00a8db163a8e3d47467ed460db3b655e63ff68b744b8ecd5714b44ce59b1131d",
		14:                  "683ca8bbbc599d07a2714d6374db81183e66edab2358f60ca2a3bd170d1e5d6d",
		15:                  "7f398f252a30228254772aa242d31a32130482eaada2194da842782c3a394819",
		16:                  "e5be18092b2fb69bbe2b4be1ec08e0da1dccc5bf4131b7cb14d5ae7742412d4b",
		17:                  "ebd00325fa21cf6937cc4ec5045366708f6c9b2f00851874a350b8af34c33271",
		18:                  "6c9f4f7dab6a0bfcd4c140eb97bb70de7a635d1129c23bfdb3ebc0b2609188be",
		19:                  "cd79eaff85d3ac35d01633c599bae13f407bb20cbf77f9877cd2af14bd430cdf",
		20:                  "a6d54bcc34b108caa43de286645da7dadbb9dc68c2cf779bd7fceb945406713f",
		21:                  "7fe0fd7cdfc80d511b0af8f9c1f2eca4a40d7d6d78efd521d177ec2e85d449d1",
		22:                  "db6979d603b63e4b33f7e6de6df4125cc161df7a75c7e2230c5a283e7044bf62",
		23:                  "39207fd55c0b59cda79710c2f69cb9618c465a79c358025bba76f4beb803caff",
		24:                  "e15223cc22102187ae71e6dc9ac772b31a0aba065378e8f3c749972f751b9b52",
		25:                  "cff960a9d79f162c06e214216ffac511b80019678ac6136ae1e7ae780a157f28",
		26:                  "31e0a2516763ba5ead0c49ee24ad090695d5ca77d6b1062d63f732b77c5264eb",
		27:                  "24425b94cff3ee10a1b22220940d31db93fbda06ed4c2eddb32f8e5568009ce2",
		28:                  "9384a2b925a4df8f5f13514e8f76beef633d94adad3121fd4c043bbbf8ed75c0",
		29:                  "453bbf2c16f41a55ff41e84da039908f6fd71eacc4b170c42d96c48cf726710e",
		30:                  "ccf0a9096e00c9b9bb38ccb5b515b9abb8504b65a0f04582e824a7d49bbc213b",
		31:                  "eb4cc0eac456228ffdbf38453e4a4ed04b10dafef16a3c78f102e25c881852e8",
		32:                  "a7d9f551c0af492da2689d6fc265dad215da5c89313f190490d59354680f4817",
		33:                  "76d62b964d0e5654f8a6d521fa45c2507feb01ecf13016c1d0d58fb865edd4de",
		34:                  "53fe2675aa86076445a53381f8b8e0df56c8387e386e07392f44be62095bec0c",
		35:                  "e8d6a5dd909b10ec68e6f4e1abad8c81fb8d759eee3bded60f1e546d230b42c2",
		36:                  "7ed0944480a33d2dd400789e54e481d055894559d03444cf01c43e94fe12db24",
		37:                  "6c11a268bf3c534d9990fc5aea3c7988a9b79442d3fd36c825e012e98f11458c",
		38:                  "17550652963aa427a1ddbc6e947b7541d7d6761c031d3965c83857cd13e02b17",
		39:                  "1fce79bd3389762cab860c79fd89898c7ab1deda738b6cadef22a84b8a1c1e5d",
		40:                  "7d02fe97892437d174408ac667917e2546349e1bd7f0471ed3a1ec9e0ed476f4",
		41:                  "9d1166709cbf7ff6931b954ae97cbc5c8d2a9de9349ecab98376baec50cede02",
		42:                  "592212e1a868e1fba9ba16f9ef8d6b3913a5cd177bfb1a4782462fdfa09c0892",
		43:                  "2ce23f6ec26ca12c66fc3e0a213eb0ea8203f9be05c01a5571bdb108791703fe",
		44:                  "cd34c17a5570f33cb6ffae3b3a69c6c89c9cfa0ae8c248a863b382d83fb0aedb",
		45:                  "d455096d2753382f2418859ec54512c96f4256249d218dda2bc56d020a7e566f",
		46:                  "fcfdfc01addcdd98e35cf5f229e2d1830464c256357418d510dc6923d9033a76",
		47:                  "399407f03b341503a77abfabe90db90c81d90c563bc453e01808236918b6662f",
		48:                  "de771c700f41929ea986fc96463118b8b84dfef9cfcc2e7fbe8afa1d0f5a056b",
		49:                  "6593a6db853bccc54778bb22473ed1dd25c9942eed75fec0df606c2d81a83d85",
		50:                  "d0b1eba1802eab079e7e217d82bfb8162047e011f44ef0127c1b84ad49114c3d",
		51:                  "3f14e192687d6e6b5e8fe6ea25f5694beecba82b8d3c3b62266699d079a3767a",
		52:                  "9a2461e03725ff43af3c45aa864e68cb2e6bec4d8c6fdbd4ebb11f45bd1b71bc",
		53:                  "d0e428346625de964b7bb7fc428f1f270685e09199d1f5a6b7be70fcdec9cc4b",
		54:                  "072e58e72f0ae0c235587e410c8afeb8dd964383ab9c2d5cce214e1a53ffce22",
		55:                  "dfc4faf1ebbcda1bfc3e32798cfbd3349644efc1a2877c89d6d40db9ade2e7c2",
		56:                  "9cec83aefa2af335308cc53fc11fa981120c596ac1fb242bce4141eab729b776",
		57:                  "0870d02c56a31144118ba8ba447ec01efc0167648d89c7a87dcd1389c5100eb1",
		58:                  "290aa5a78cc59b165029ba95a3c140fd05e6c6150e5a40c826aab8d04e659836",
		59:                  "e67722187c815c0da56602fc9cd58c5db2466e070894c92615bb3a00a8ef054a",
		60:                  "2e1bd56493ecae4959b09c887757143f5c083d673fb49c89b962fc74dfe6fdd5",
		61:                  "83478b621afb5b479031a965c9c894fd0f120a6963da8878ed2b43389b8d867a",
		62:                  "f82d6fa01901917ceda5651c167faef7349af4d53ccf1d939bcd059ea00690d2",
		63:                  "eb2053d8f88f09a4acad346b62476ada3fe41261088fbec2a51e56a0c2b3e8a0",
		64:                  "cbfebc859d823fb4510da8a8abe12fbcebc60290d5236198612f025e07326216",
		65:                  "7766133fa9abf8fa96f24acc1e95167c8eeec9396a7913129e83d389a93e8aa2",
		66:                  "ae01910362b2f5eed06a672e7a0ac1cb9c945e961fed6a67e89a13c866bd6d9b",
		67:                  "f78aeb385934f90fbea305d9cd1096e4f6b944f9d941ac792febd2ccf00fea69",
		68:                  "a03d170424097b4576870f182b66c311d9fce8c71cc285c9e81a9a9349261039",
		69:                  "d5767026c314ebb1e9a40f206518233f797b1dfbb0034a6735dd4a2fb3a4afd3",
		70:                  "997297873526ee90c92a1885d8a6036e712ef6a3f7e7f6a6989084be9521c5e6",
		71:                  "ad94150857c4d131eceb2196ce67ecfc655fcb817eb6f874ff66a32676814bb8",
		72:                  "1816de03fe01c97902ea99c302ce609489e8b4c234ce6c6bf35ea4a6bd8064b2",
		73:                  "47547df34d309d98a935eb1138ab701446b7c6abf39bbfe3f6af78c5fb076840",
		74:                  "21cd2c8af914af4aa0c7e7d5ce90f10ae55f8c91674b7463013dab15970c0bf5",
		75:                  "9bf8477218c1de1524d756d5ec7251847dcd0dd2310b628a1de21fcfe15f3a3a",
		6266422275274523920: "c40a7e053d78bfe157391d38b93853ff5f8d3a1a6a94ca5c38e091ad438adfea",
		8698930662800389212: "74340534acfec168ec80ba6dcef03231d7ca0be9ce29237e90b47eec4b5609c4",
		4690687541886341856: "32c2157c6a82ef140beec21bac68bb820dcf2892c01dd4f194ad8f933da9eb95",
		8345697863695029214: "5bf47259492d484ebb5e321d5716a4d44a123eb5ef7e79334fc9a1f07029aedf",
		5533172714239099969: "13348562b5eb0d8b5afd94aab80b7c7c68b2f67b61cab9bf0b00aff9373566f0",
		8309265505553766007: "7ba218606b7d5eb63ee0150bc59f530d36d9a414ccc0655816b71b4abbdbd773",
		7662946344254471255: "fcc6e04e95fd6f2f5878be17c36eb464c6862beef3247abccc08375d2ae52376",
		8636846111123279531: "e96e9f35fc665b586b456645e90205f28d47df4036f901a4d18b60f297f191b7",
		4742250286116454711: "123dd59e020516fa89fd4b2da432528eb84da88e1bba1dbe7aa6afdfec6edea6",
		7138779646778361808: "379e8fc7a27e2dafb98fe0594e1cf1dbdf5e29f54e0bfe73ed64cf3bb966f42e",
		5027580710108893348: "3309602ca44e15b18a79b2a2570a1309345ac11ee0c55a95811bf6a98273d942",
		6957679938387030439: "95574b3e472f75edd444392529a6dd42465971ba84d5189efd170fad9de30f29",
		8308553114436964378: "e91934efef9f17703251fd8ed8b81858f05589d64d1dc6c75c4eeed7944e67ca",
		5328519665445684138: "d19cebee79de40325dfffe0fee548c7199fc0862cec92013059703b9d2e06dd2",
		7686289972988133898: "ce72c908cf11b0b44f4d3aea76cab62af85bc0070a816d122ed06ad9fcacf5d7",
		7709960682164761322: "8b292867518347d1c43323dd450f57487942dd2112096a9996ec290a198ee219",
		5868708986517122487: "95f2616c9b893b476e7e4f5101a17e830f41535c9665dddfc134224e2113398d",
		7621534600253817095: "d57164df4ad743751b5f85622faddc9b593586c4a4be805453b86641993625b0",
		8813813042018312995: "6df778eabdb95ce31fa8cf2e58e19ad7a441f661d634ae2fb2ecf580e0949fc9",
		6383411372155836723: "f708e44df6dc3e7fd1b86ad8565aea8919b0e5511a244b4220503fd123724271",
		7420096450608568557: "553f404c1a07219f6059de76a48c47c2f1ed91f205035b3656ca6003413bee25",
		6777535971988712097: "1d798571d227e0debf9d59b0fb715935e9fff2a5aa6777554704b548fb6b1077",
		5492153067302098668: "234deb83b3285e711f8d035245262e9e34f7c903be2421437e2a82995a4ee636",
		7530033455218366417: "213542beafcc954960b9e14c416a0be1840142678e452acf7566722051b2fa49",
		7936716332606580875: "0c95496959023fe7de9f93fdf111a4e8937a5b0353530fd08268ba9b1d2e7298",
		5996803182113455453: "a337ba294d93a7863569fff1ef515f6ae40399c802c3288126f62daf73a7f779",
		4932263421626873844: "8d72b76f0277c2857e1b30e99cdbdb484ae148a04a742d7dae7c0720df66f079",
		8284636581704247386: "923ce9b8df4b92b65f0955b44c249df40fe804873a7376cc484fc45fcbd297a4",
		8259128470996866749: "74ab33211212b1f4ae51f9ff13fa7e6b5cc4f06ce14ac26d94a2e1f77ad1b720",
		4682754731757554205: "da1e4f56978453ccde3a4f7b79b52f6a6f54b7b8614a07b0bbd9d252dfa709c1",
	},
	"postgres": {
		1:                   "21d634f2dd7b1675438cded1804a9ff2808dda0f1d10517a93f2a0422a80e1b9",
		2:                   "54d5474eff99f479555e70be37f9d4518eb05e66d52e41fffcdd8225a0a5791d",
		3:                   "ed52880e4fa1d40f98254ff466ed402a73759453dc29f79751020c3de426bcc3",
		4:                   "df2b5aeb7e7759ce1a76e88bf2c994ed8464a32dc1af3186f51c65a627c46e1a",
		5:                   "0f44e7e04d8d4869aebdbe2c12ee18f537b879cc3a49e88860093a408da24f00",
		6:                   "38234a668118a6021a7eca4401952f72b063ac0277f2bafa2fec8e488aa4f1c4",
		7:                   "f4d8155e18eceb74f461f989e7c4e31890757e4c72a647a4633018471c1028d6",
		8:                   "5deada4fe6d5df263470afa2678793d7629544d72473477747be2b6d51bdf86e",
		9:                   "b9e15d70ed4be9ee0e75415f424e913666a8b84a0ecd61b2b321d7f099962bd7",
		10:                  "9756597e6b1e95b85511691889888db292c968cd0bbc1661aa88e0c9c49489e1",
		11:                  "0846a6a385a5aa54eebcabb790b364dff487ffa4bbbfdd16c2d5c77c3b5e6044",
		12:                  "9e6f7dfa2adba65df32790918a1baf57b437342fefc72d90eb38c7577d4300d7",
		13:                  "0a53d06905eddcd2461153c263604114dbae38e206780826e71fc7757049a1d2",
		14:                  "72a259f0a5311123f5c00a7dd5597b521962d21c1ac9989482c8af09b04dadd1",
		15:                  "445df4c08c59ae2a8cd83d141ed8a35ca5a4c67a5b7aacbd876c359f150d816a",
		16:                  "c9ebb7a8f74a70bad7378e2b12ca2b987085c4e7b04d9daeabf48edb73289335",
		17:                  "1f2d42526de75310b5bf8e5bda1e88ebaaa99186eabc0a0081f635fc3e84c1fa",
		18:                  "a4810997af6ebea9c6c5979585fe099e9f152c182098f28f09d3502de239da44",
		19:                  "efe54fa7ffdba96d60e4d9ff240c2ee4214b3e55e3ec2e92f7297aafc2ff7d32",
		20:                  "5709b516a28984252fa5744abe5d22add142d1c80c305bafa9c6046e19ce8e99",
		21:                  "2734cb88402a4ee059b3171a967ed22085b698cc3942e23388af7dccbf9fbcfd",
		22:                  "7f51173e75fe61ff6d1ed336a9bc4a4bb5de4a1a0a123f8976fcbfcb529222b8",
		23:                  "11f0da4e940d7da2ad908d87ec8f876d0f3d91f2ea16f076ae171238830cfe16",
		24:                  "7a365798489a931037fe4d1f60fb40306f0f9d70b161a00285c51a9ecc791e1b",
		25:                  "3fe3a8e31ee5a2ffb3b235a319e035b577c780d95d1bcb024b7d3685181f7f30",
		26:                  "202145ca7eb096e1b954498ded3bd707ed49060835201eb8ff0ae8dd9fedfb89",
		27:                  "bac3bbb65c6e21639208683742655b47fd8d4def01e47429e14ef8438d35869b",
		28:                  "846c1ed6a7182c5af581a0397b4f6220b4213b93dc7683761e695dae428a4654",
		29:                  "448df38a448f062bf6281984ba0f5f7e9b7414177da62531502ef8985d424fee",
		30:                  "7f21c1d8e41b6aafff800bbaa527474ef3700c93af21f4fd92490da5458a4d37",
		31:                  "2d9884c3fc7e851ef6610570cce91bb717498b23248ad7c0247154084b5c7b47",
		32:                  "a1ec9e4c0a183fee0df8ad8e18e19e69b75f8cebbef14f0425030c94cace0ed1",
		33:                  "efe03e3d94a4021703cdf0b7acd3c5d2472f1d08c59d75f0321cd8d4a997f49a",
		34:                  "75dd9ab243d60d81f53839835fff981105b4f4f9ed93a4189dbe7e0185f4be76",
		35:                  "71b07f31240f72e1ebee36ee2e4487d0dfaeef41502c31501af9a4dadb6d5dbf",
		36:                  "13176a6f8d733495a5aefcb96e0e98d85a9f69962b34bb6d940fb2138150aa9d",
		37:                  "b09ca26f9ebb6fedaa4c1954c80f0320acca8db229af5cad07871e6d59add736",
		38:                  "7578dfb4808d4709caf4eea40d4ebce0cfa4294599be4d5bec79aa507fcf829c",
		39:                  "c06f90bcd308d436e2b0ad060e741a76a979f02e3acbc541a5cb76e5181c884b",
		40:                  "b9d1630c8b79fcd5972b4887ce0edd4e8711294c340ff9d69cd092eb6aaec48d",
		41:                  "fbea17035d4cef2604b08b9b89c5c095d995fbbda41b74b6edf1d60987d9424d",
		42:                  "df69994b66c6f95d4d9e7e44d59ab7818f98ea9c65527b890dc6a0519d375ca3",
		43:                  "2f073de1f3e3432d1e99c738a44ec54e57e8d48e378dcda8045f4b97478821a9",
		44:                  "ddac4b2860da865765e6e250deb00defe5b7e99ace35088c1712dd1ef55286fb",
		45:                  "71785e943861864c46d363c5d03a7e4e51eb35ee2d95a859c6a771fc1a7109b9",
		46:                  "9391bb3e3555b4e8dbe499f215b12c52ce324e55891715072c7a4caa9b304ad0",
		47:                  "879025884e1c83a2eaf9afcee7d7c357a67918633c79702c1769e776558e8a88",
		48:                  "e6e248fe5117898acab5a90c04624f2bd2a422d4ee12a4d40f7a22a8381d72c6",
		49:                  "93da1b7ef5b9bd9f55d9ecb0042e983f676452b53351d5f7bd06030537fe21c0",
		50:                  "d227a3782e5561b860645e97c92612d4e9202993b81cf3b7bb9c36e8715bc4cd",
		51:                  "e28f6543192c1c066a075d21431ba99f1a71dfdd14bd0320c5cfabdc78885022",
		52:                  "3254469e7c4b53713bc365175c8ce0484fc790c9b20b57695aee105b517a4fc1",
		53:                  "101643e2d344248f5d7be1cfb7b9fdba2a99e9f1f5a0e893e44b252b7f85728a",
		54:                  "7e50c355b873d6ce6807a72068f509345d6bd3a58ade1195f9a866325f0eef24",
		55:                  "fe14bb1d85ac39ef1170093728eaa6bf51958b5e85943bf8ac5f2f127d6d0b8a",
		56:                  "329924c927c6bde73d4ea4b697e2b12e6297de5046f2ea4d6d951655f8c4b51d",
		57:                  "1b658babb9fd35de83a24485c09355cb0adda449a7514a4865985b417c9c3889",
		58:                  "7c75fc2ea4e7259faa589f56fcd50f7c734256e53f77c1e868a040990fd684c3",
		59:                  "e1e5fedf251988dae37209c141908ee09cbafe4e258800c7291e6a7a0b7935c4",
		60:                  "bd3b96f48edc1740376e78d14636871052b84fe16d70f9808e143f6d042dc2a8",
		61:                  "acf3699a06dae5f012f84bbc856ad92f21d30ac7aeaf84e860e0d23eee9d15cb",
		62:                  "978bbf12b2df04ffc110761c5007c49f819d02b38569f2c86c5147ad4ca10b36",
		63:                  "ce11aff1e1ef6157d89dba48b86b43f3450e486781dce98d07bb9240f4f85690",
		64:                  "99171d903315ec02556615ea6e4b4bc33173736093f726183ba29332b08287ee",
		65:                  "f17432a892b262486b6332da71c6f681906748f228cdbb506cd236eff2e666f7",
		66:                  "5b48bf65161f02d2cf91083d759e2f45526e615171181bf735e34f43d24d8ada",
		67:                  "bd08d6ba17a98da2feda505a06eae6c389a8f8d3e6e4c4e03612f42bedf21eab",
		68:                  "b147e87979751479bbd03240ac1be9cc35f4bacc999408a580fb54ba49f884e8",
		69:                  "300110eb7cae891817aaf9bb50a0c9562118ce56f3768cd1b3ec0eb57f123933",
		70:                  "964259656c762f1be9490cb268dd0db3e8aa267c40d8166b079660ff4bbf62ce",
		71:                  "d0467764895e4084e8ad53d655809f7de2488e161557959698b25a3fe020ba80",
		72:                  "117315761431f48d7a745417dc86f3e125d76976c1e3596dab25ddbb82566e58",
		73:                  "cd58ec1509d8ed8d3abd8286040cc95e9f8f5178333b2c18e7944a8dd69a8bbe",
		74:                  "f7d069b0b3a81e4b868111d7b0fbaf465dcccacb648a551c1f543bd2a0099a76",
		75:                  "f6c985c6c83f11e2b5829bae7b16441dc9659bcab57d9ef4af18094fed5c2051",
		6266422275274523920: "83d30be548d5329933d53d715e3cef7e352e664355ef9b37b1a05e81909da77d",
		8698930662800389212: "49bd831fe6190a6efbdf742f7f95cda8406bbadf3fd5123bbfe168925b73d1c8",
		4690687541886341856: "1087642c50d0fc7b2dd50fe5f99a7fe0240dbb1bda0c6417bc84a9c2c76db283",
		8345697863695029214: "0f54c172b0d1fd01e5397f055bce161be0d4ebf5940e9834ae9608f7bd34aa95",
		5533172714239099969: "17ca1356eaab8a79e17388bea43770742ad3f2d4bc95c275e6ad05c19b03c17b",
		8309265505553766007: "6cac5c404ef80c59b10835e2ab0b766e5e7c32cb2268d68fef77e25e9d2881e6",
		7662946344254471255: "48031edb7f568c2ca8a872cc4456990d02aeaf64fb497a98075289fa398c383b",
		8636846111123279531: "ec91cb70d97d414bc6e5514dcac033a8e7396a79bbe38750b9087d373a6100e5",
		4742250286116454711: "8b21ca7c6942e29c84fc0af73e5bc97b30e8868ab6f609c308e4e5aa2a9bfbb9",
		7138779646778361808: "218186ea59622ad9f789c57ca497f102f8865e503a7b9b7f52c3e1c5656d07f6",
		5027580710108893348: "a4b40c5e29822427a458d523a8f21dc21f07c16971672098aedb12ab7c0f159f",
		6957679938387030439: "8b579b44e59e9e721d41fccd71c7c23f74c70c287b56901947d83bc03ab18de1",
		8308553114436964378: "01e9a1db91b21230e5a1c33f4a74ca82d1a579237b5819cffb02506415b1d76c",
		5328519665445684138: "0f666d5192da28a596f68d8f81dd5b48cdc69e7a46fb47a05f100b728f9cfae5",
		7686289972988133898: "9393d29103bbc4c7c49ea48224492361a23de75a1fd79221a3dc7953d7bcd162",
		7709960682164761322: "d456e2bb453fc5a01404ebb98ba2b5d720c78056eb182f2320d618a13e1303ec",
		5868708986517122487: "5cf438589f83b333c7df1c18ffd947dea4ea403d3ffce02bb0a083e8723e0453",
		7621534600253817095: "bb4a5caaac9326ede8c02709e86c2db514f85469776c03bac57444fc8fb10a57",
		8813813042018312995: "3b3a9965f9a585cdb5fa625130546f6227118eb54873dbb730ba9f4fc4f59312",
		6383411372155836723: "773948a73b3c57a2c0e69d6dbfc0da8a4ec80a2eb3ecfc8fd6de09c10c40f1fb",
		7420096450608568557: "7b4ee370504fe64f52959ba20220344a76cacd5bf6f8f3f2c0fa0705dd84ea64",
		6777535971988712097: "65b44b81bbe25f143e1b3d45c061d53983770b1b20823ae6ee46cc6fe0439f5d",
		5492153067302098668: "59a25131f61c758af3be10af4057779e820543ed9a6ecd4d2b9c2a6ec937d95a",
		7530033455218366417: "718e1008785737267135e884d96e1f91fe774a0d9e5d2b5a57cbb3cb863d699e",
		7936716332606580875: "f8f170fb30a0bce74c69edaa02087fea735eb3f4b2d69ac00ed47cf51a8aaad1",
		5996803182113455453: "5ac9dddf85e7d91ec535cc180e83e4e358420019174529015c53f9da61d58a3b",
		4932263421626873844: "0c58bcb021e7b679c8b22dc278c9bb3b827f4dc227fe772382e6b99595d72542",
		8284636581704247386: "94ff6eab0294e95c0220218a2813b9303b9f29f8b1d27a0183a64a58b919c1c5",
		8259128470996866749: "ea74e0894136eed5a97e42dbb1b8a4c5a20ebb935f68d35534e1475badd4d7db",
		4682754731757554205: "eb32fd172744816ca19333c958bb1f2c5720ecbedcf49a7ff809e466d96c6c57",
	},
	"mysql": {
		1:                   "c7fcf43f66c587e3ce22212f7bc6c5464b270394fff2d80bf064471dc424370f",
		2:                   "35778d01f42c944a6645726e96292fb2dba72ae4de934bde81c888c8e782c40e",
		3:                   "45983ae63f0a6246b316610dadb701abd5399d1b6ba880d442b3c1136592f946",
		4:                   "cce18140643c420927fd8dbfe8679092ac457f8fcd4600e825bccf7c7d710244",
		5:                   "0927db89cd8800dd2065a10a0626c469711eb436132e0295c71d5013bb54f0cb",
		6:                   "9525394df7972f1291b3b480dd29c8da36057ed8c4c0198279df3b2a4277c3d9",
		7:                   "1693a3f5fb6a5113e2fbb2b70f65cc9493228034030ee56b5978c5c8f35d2124",
		8:                   "c10f8f1672077813d689ea5a48d906d33c80a5b12ad5ef3a2ed04dd56c78533c",
		9:                   "ec0476dd3dfbcae55fd0ea657d763aed7aa40a8def60336ebfbc332c5b532881",
		10:                  "4fcd62d184615e4a97643126cd9580c7c3e41cf73da0263294d4f26b8155cf38",
		11:                  "b172e4c7ad4e83a1cf63244ec9711917f5d658de7ec3627e306ce2b714490293",
		12:                  "a53ef5e929ea3278beb93a5b9baf836059cc3a1b0a2387d89d53fc5bcddf356d",
		13:                  "e9caf7d8ffa11958f8d3bf801098eeb114b0b7e348297fdc2b6aa719d4bc8d6f",
		14:                  "5c18611ad3bff84f8e997d82a2779fb3b8d890b5e710d4f8f1dca08df6aaebc6",
		15:                  "2c50e001859c00f0bf55fd13a1eb03bcd3a83db8d05ac680bda12be507dffa77",
		16:                  "e0348cee8f3211954daca467ef92e3a19002e4ca6f825f64ca5b1125c0755d00",
		17:                  "e678c0c5b12a6487e3eab67e9a5e98911b8ccfe63ba15b3e8edf0edd90bc4ed3",
		18:                  "e37501d41e1117d10a12cf8447425a4a4f69b57d605d3b400626d9ef26198c7b",
		19:                  "30ff0d1c9d3646c677933bc1d8858e20d21172d984c3fbcdb2d5a417d8c69b18",
		20:                  "a9ad3eb5184111134032821b22d9bbc1e69dc7ee10c2b638b94ddfb18b07dd2c",
		21:                  "d70f762b81805c85d7290b60253c48f70b0f6de569762fe558d6dacb2420f83c",
		22:                  "99d915ab7bcb147930d61d446e3303f6d515a6dd8a946ed6f1d9ec53cf86335f",
		23:                  "b46ee9892ec5700267494d4df91b993eeee1444f5466362af8888a1e49b5cf73",
		24:                  "9dd0b70e6c89d8a260d5968792dc4a7f731b8faac68e87c83937a2636903f1ec",
		25:                  "118b41bbbeb3ce5e6d7ad92640d85eaaade9c8b38db392ef2d082a53c4075431",
		26:                  "4011231e83eebb23582216e704066607fb73a7ab0280fdcabead9a0c47d03ea2",
		27:                  "6ea25ef8275d610a848b5042af043abc037940a0ce80e27762ad00915f5eac58",
		28:                  "d5aa2a16ead1796ff70bdc9277cb15c2437cd3409a447b1366ee7ffc7f5bcea3",
		29:                  "a5f44651b57fd886a749f851619c767f7c40def6fb46cab419bd317ecefb2a25",
		30:                  "ca97c3236b23bb67659877df08fffba4a2030c22c903e0a32e7f32445737d660",
		31:                  "12ed6fad42b4c5fb070b6836e292a33d6916b1822bde87b5a8690a72196f987a",
		32:                  "899e16b22f85afdeb130d512bf86cc747272c139ba14cf4943cfd3c9c6d2f048",
		33:                  "32ed7a247e950b8c72141ab756891346065e8afaae28e225fb0e5c8dec5046d9",
		34:                  "f2079e906ae9b6c9b0ba333b7f8ad9d9b7eba2e34b35253d7d56a22a1fd87104",
		35:                  "71e7d472a1a4fd1a9ea7cb1c5e5c840f7c4443ddd509aa0812658708fd332242",
		36:                  "df6fc849fdbc65c14c556bf7e6cd13eec392f343e24b7184363873855b5a866a",
		37:                  "694b91ed5919124ceb86ec752889203a18f44ef959c7a53655bfbe9e2f154199",
		38:                  "04b85469696ffd48d999693cbe9f095006edca011546d2de53f28d9998029a72",
		39:                  "e23bf16b7854a030e0cbdba21194fcf031d7a1f7ea96f66e5f186654ae304a01",
		40:                  "da188fd7d2f89a9a0d911ca4ccb3102ea984b444081df1f791615f305c8df9f3",
		41:                  "042dd363ae898449445d8f4e14cbb908948ec763f622af06819c9f1f3d7a0b92",
		42:                  "1309928e375d68034b9467b19e157dab93445dd7266517061d3de733f75c44fe",
		43:                  "8670d85bc97650da9556fa2c6e0243691968f0b21c8b2e9fadef098a8e66e177",
		44:                  "544cc905405e645a52c49dd30577ef251180449fedf8997d7faf8f9dd1939350",
		45:                  "25128086f559c1e8131c071ab73aee9e52e52e1244ce06349f081bedb8aab85b",
		46:                  "449903f3a97b93b95213b0d03877abd021323a2120dbd259f524ef2034c61eaa",
		47:                  "85fe618bfbf1b9fe7fc32c77fdf7bde0ca9c603d95d3c87fa9e6338ca723045d",
		48:                  "7d466da39d94c6c5793542b72f081b30bc6f69379de31a80ca4853bba008e853",
		49:                  "5ecc5515130b1a20e2ca944cca15753885cfea8bc6a8ee06c6c0daee9502397d",
		50:                  "86e3a122a76ecd5faa524bc96dc1f7fd2d3532e9244d6b3dca9024c331f79f9e",
		51:                  "69d8f70a2e96005efd308a25f8c570afe15e446c399ae906263d47ca9ca3a9a1",
		52:                  "baf7500dfe50267e63e88e25e52800299ab7c69e37d139df64c8f62ff6f89558",
		53:                  "38a9490bb43b66a5226b4286f22e326784d9ad169cdd4ab9b84d4e3e29319aed",
		54:                  "778d6129ecdbf5abf1a818e555daa92a85665a8076bfbb9b5fbdc360cd731920",
		55:                  "12c666180b0cbfbe5d342be215d11418c78924f1dbb7def94d34a188a4161460",
		56:                  "6400d2382b548bfdd3f511de843e9aa100ee44856a948764a09df54afed9e0a4",
		57:                  "d931da031402052189abd52252f340aff54a906b3426b205574ab10bc4274d90",
		58:                  "17c46be014a10352a72b740583e2fcdd59f5c766681cc48aa12972a019166bd6",
		59:                  "b0de89ae8dc842d29a0ff19e0efce61552b2ea3d993f0f800584bfa95ce5a800",
		60:                  "12e0f70678b77d583a5c114a3aa076fa94dee4985f069ddf8d5c10a6ef8db316",
		61:                  "4453a87c437ebcf2c20c23441e336edd266495f2babe8bc9d8d552ab7f095bdd",
		62:                  "9f55b127c223ab4648cc5bc892ad0fb6073908a837ea27e5a5bc7d592740f307",
		63:                  "28c6562a630d27cd041dd80e706cdde160e1d5029e75f5448ef8e7e53dcee7dc",
		64:                  "52efcf5c5a8e40eac8ed7f7d416cb5c96e867cd81d26d33dba93470616b976a6",
		65:                  "94ee39404742f7436361dc76671b241e4ab40be9f4b11248de03d01c78d15658",
		66:                  "99866b399f12aa362d8184bd8d23c8723423c2ba92d14bae384a2616185370de",
		67:                  "26e4cd1edc8a84159777e2fa7dfe7d6e6c8d062ab1cfbc1d59cc760388fb95c2",
		68:                  "68b040965d62bb7706f5b5e8a7fd4e6e57a124ce73d851b03ccefa1fdcb3a5b7",
		69:                  "2dd81a8562856538ccd899f797f4ff44c64a62e1913c491f7b7cc5fe817822c4",
		70:                  "d64f021c1753b0f22b05e6626e1bef6b7d249779231be6513fc55dfa8454ec93",
		71:                  "ba0cf7a8140cf71f0cc8acc5612f144176c05328811078765ad5f31832330fe2",
		72:                  "458bc6631206e765c2ca3bd6dcf11a4d29c63ef7ee94bd1e3449856a0fed7bed",
		73:                  "6512309567f90c34373d1ee7569a5edfbe95b84cb3ee9cab927af5daab3d963c",
		74:                  "81bdfdd4d40d63425d9882ede581cc3414e60875b42cab5816e31607f8c9de40",
		75:                  "dd4ed6608eabba7341f010af3a491054ccc065f5276955d479c7eeaa7d137e90",
		6266422275274523920: "7ee6108d30917e301f47ac9b6fa8c4a458a9d6e3a53b802352b7e422b6789226",
		8698930662800389212: "765e0ec7dff349d94cbc8ed6e7a3802773b57562c09e3ce7768647f9fffa8e9f",
		4690687541886341856: "86318dd983af84a4511890b456850c7be7252a848ce692cb1d2b6e71020192dd",
		8345697863695029214: "d1fb326222915449d70b9656d2bdf640602645adcea1b082be2c8c77de146966",
		5533172714239099969: "833c9e295bda3ad65e25c19e741a2f264df33d9fdbb8f649a7a756f5cd41dcbc",
		8309265505553766007: "2db8f02c354cae66191f507c47068f78f9f18528f5901ad1df1f35a4e2e704a2",
		7662946344254471255: "1427502329e58350dea6353eae752b1c12e8011e821546a6108787c56e6b4703",
		8636846111123279531: "92d69360480e2dd94969fbae0a56ccb71ecc5151c7665c8336b1b12a179696c3",
		4742250286116454711: "f5c989dad37c9f9624e0f6d6179e22dcf05d06e809be28b6b16f354d356603c2",
		7138779646778361808: "8664cf8644122cb4658248aad86699db129fdd7a6505fc475f39c9dd09a71309",
		5027580710108893348: "d2c7f9028ccd89f7212ac0499bf33fa6714c9f94a5cd1a31e5ee4f346063cc8e",
		6957679938387030439: "7f7b46f7428460e135b5f3204f4d62e70fac91a0ecfabd695acdc14b070fc1d9",
		8308553114436964378: "8795715496d1426d1596cfaf21181f89df12ae288b90e77cab1f2264071486ce",
		5328519665445684138: "c0579a9267cccfd329e49e825a564e0b991f70802e4200d126511f59c2be04be",
		7686289972988133898: "bcc78c3cf236d024aa639d5f29dadda325db95a2186c6526840e0cfe5834d3df",
		7709960682164761322: "21ada77a349f7649c007c23433a930e2f984350ca8f8d88a8b4ec2b2920b7bc3",
		5868708986517122487: "c96e1e5d1f9613a1a6f2b1b80ea6840582cf02acc1e3e34e6085f17c991a53b2",
		7621534600253817095: "636c98d0f5a7982fbb84c6c2c8cc8d7abc171f9258087d80da5bc5d3df50ac61",
		8813813042018312995: "57d62f8f9ed947b59f85ca1dbbd302009885c6f5cd46e1133713f22a555d2fa5",
		6383411372155836723: "ccef441f1bcaed1551460d33c35b1539303958fab666f8f33362ffb1b9f7a87b",
		7420096450608568557: "f3e8d7136a3f12a58ddac285c1cb8a0e511d99b17e5c84269dc1767457d79e55",
		6777535971988712097: "49dfb4f34faf9e60035c0cd6367439b529803d9dfae03f455f7e3f8ef31b6840",
		5492153067302098668: "3f8464409c66579ae4b21025fd0980d31993d7499b94c9f5f243ef4a854efd33",
		7530033455218366417: "d87a1e394bf36e24b522923db22b6fb08ab330bba06c8241f945cd2b47a13cc1",
		7936716332606580875: "7b62b3e80d80722c1991d923949c9a7342066cb1379c72d4ddb39e965d96b819",
		5996803182113455453: "2444d11be29e7b3c3efde14fc2c2937791c8ff5e721a5ac94b7d778b6a7d5f3e",
		4932263421626873844: "94cd14834263090286d592a298aabf0e2bf4645b0ac5d7c6e59507e93670d53c",
		8284636581704247386: "8db236b8dd498e0d43f1691ddf0d060675bcb5038b2e212de38d6767f9f92c9a",
		8259128470996866749: "6176e22ebca8aa896b8f5892dc7838553cc685d08f93b4522796b238679075fd",
		4682754731757554205: "b5f39e2e91ebdc32e098668e0d36fa59a5e30ad10e821c2fb5765ae70d262ce9",
	},
}

// TestReleasedMigrationChecksumsAreStable fails when a shipped migration's
// translated SQL changes, which is what a database already carrying that
// version rejects at startup.
func TestReleasedMigrationChecksumsAreStable(t *testing.T) {
	t.Parallel()

	for _, dialect := range []string{"sqlite", "postgres", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			t.Parallel()

			registry, err := cachedRegistryForDialect(dialect)
			require.NoError(t, err)
			pinned := releasedMigrationChecksums[dialect]
			require.NotEmpty(t, pinned, "no pinned checksums for %s", dialect)
			registeredVersions := make(map[int64]struct{}, len(registry))

			for _, migration := range registry {
				registeredVersions[migration.Version] = struct{}{}
				want, ok := pinned[migration.Version]
				require.True(
					t,
					ok,
					"migration version %d (%s) has no pinned %s checksum;"+
						" add one in the change that adds the migration",
					migration.Version,
					migration.Name,
					dialect,
				)
				require.Equal(
					t,
					want,
					migration.checksum(),
					"%s migration %d (%s) changed after release;"+
						" add a new version instead of editing this one",
					dialect,
					migration.Version,
					migration.Name,
				)
			}
			requirePinnedMigrationVersions(t, dialect, registeredVersions, pinned, len(registry))
		})
	}
}
