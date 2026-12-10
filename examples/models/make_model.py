"""Build ``tiny_cnn.onnx``: a small image classifier for the ONNX benchmark examples.

    uv run python examples/models/make_model.py

Three conv/ReLU blocks and a classifier head over a 3x224x224 image, with a dynamic batch
dimension, random (seeded, so reproducible) weights and opset 17. About 0.4 MB, so it lives in
the repo; real models (SqueezeNet, ResNet, ...) from the ONNX Model Zoo work the same way.
"""

from __future__ import annotations

import itertools
import sys
from pathlib import Path

import numpy as np
import onnx
from onnx import TensorProto, helper, numpy_helper

OUT = Path(__file__).with_name("tiny_cnn.onnx")
CHANNELS = [3, 32, 64, 128]
CLASSES = 10


def build(seed: int = 7) -> onnx.ModelProto:
    rng = np.random.default_rng(seed)
    nodes: list[onnx.NodeProto] = []
    inits: list[onnx.TensorProto] = []
    x = "input"
    for i, (cin, cout) in enumerate(itertools.pairwise(CHANNELS)):
        w = (rng.standard_normal((cout, cin, 3, 3)) * np.sqrt(2 / (cin * 9))).astype(np.float32)
        b = np.zeros(cout, dtype=np.float32)
        inits += [
            numpy_helper.from_array(w, f"conv{i}.w"),
            numpy_helper.from_array(b, f"conv{i}.b"),
        ]
        nodes += [
            helper.make_node(
                "Conv",
                [x, f"conv{i}.w", f"conv{i}.b"],
                [f"c{i}"],
                pads=[1, 1, 1, 1],
                strides=[1, 1],
            ),
            helper.make_node("Relu", [f"c{i}"], [f"r{i}"]),
            helper.make_node("MaxPool", [f"r{i}"], [f"p{i}"], kernel_shape=[2, 2], strides=[2, 2]),
        ]
        x = f"p{i}"
    w = (rng.standard_normal((CLASSES, CHANNELS[-1])) * 0.05).astype(np.float32)
    inits += [
        numpy_helper.from_array(w, "fc.w"),
        numpy_helper.from_array(np.zeros(CLASSES, dtype=np.float32), "fc.b"),
    ]
    nodes += [
        helper.make_node("GlobalAveragePool", [x], ["gap"]),
        helper.make_node("Flatten", ["gap"], ["flat"], axis=1),
        helper.make_node("Gemm", ["flat", "fc.w", "fc.b"], ["logits"], transB=1),
        helper.make_node("Softmax", ["logits"], ["probabilities"], axis=1),
    ]
    graph = helper.make_graph(
        nodes,
        "tiny_cnn",
        [helper.make_tensor_value_info("input", TensorProto.FLOAT, ["batch", 3, 224, 224])],
        [helper.make_tensor_value_info("probabilities", TensorProto.FLOAT, ["batch", CLASSES])],
        inits,
    )
    model = helper.make_model(
        graph, opset_imports=[helper.make_opsetid("", 17)], producer_name="orchestrix-examples"
    )
    model.ir_version = 8  # readable by onnxruntime >= 1.14
    onnx.checker.check_model(model, full_check=True)
    return model


def main() -> int:
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else OUT
    onnx.save(build(), out)
    print(f"wrote {out} ({out.stat().st_size / 1024:.0f} KiB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
