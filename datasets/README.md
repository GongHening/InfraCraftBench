# Training corpus

[corpus/](corpus/) contains the inputs for rebuilding `corpus-v1` from Project Gutenberg. The
[selection](corpus/corpus-v1.pin) records the source texts and expected stripped content. The
[provenance record](corpus/corpus-v1.provenance.json) describes the published corpus.
See [PROVENANCE.yaml](../PROVENANCE.yaml) for attribution and collection details.

The [training image](../images/training/Dockerfile) runs [build.py](corpus/build.py) with its
[build dependencies](corpus/requirements.txt) and [corpus helper](corpus/f3corpus.py).
Runtime images or [asset packages](../assets/README.md) deliver the assembled data to workloads.
A grading run uses its task's own runtime checks and does not rebuild the corpus.
