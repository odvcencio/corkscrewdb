package corkscrewdb

import "embed"

const defaultEosProviderID = "corkscrewdb-omni-563k-embedder"
const legacyDefaultEosProviderID = "corkscrewdb-default-embedder"
const defaultEosProviderArtifactSHA256 = "f494915a0d78b24205d5018bb701bf40cabbedee4bc8b96b6a1920b19131da5a"
const defaultEosProviderTokenizerSHA256 = "64cf63223cb3f97125040677a573e6ab6c625cff1f6f338f4e680a4c9f7a42f5"
const defaultOmniEmbedderAssetPath = "assets/corkscrewdb-omni-embedder/eos-omni-563k-refined.omni"
const defaultOmniEmbedderSHA256 = "aaf763e90cd93367f3f3a971572e3826415518ac0e2a31f7be058011537c5285"

//go:embed assets/corkscrewdb-omni-embedder/eos-omni-563k-refined.omni
var defaultOmniEmbedderAssets embed.FS

func newDefaultProvider() EmbeddingProvider {
	provider, err := newEmbeddedOmniProvider(defaultEosProviderID, defaultOmniEmbedderAssets, defaultOmniEmbedderAssetPath, defaultOmniEmbedderSHA256)
	if err == nil {
		return provider
	}
	return newBuiltinProvider()
}
