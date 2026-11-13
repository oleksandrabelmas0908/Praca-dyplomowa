# The replicas each cell runs with are flags in matrix.yaml, which bench.core.runner writes to
# .env and checks in the running containers before the load starts
from pathlib import Path

from bench.core import experiment

experiment.main(Path(__file__).parent)
