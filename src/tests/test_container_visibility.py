"""Launcher refuses container campaigns whose inputs would not exist inside the worker container."""
from types import SimpleNamespace

from flux_fiction.ensemble.campaign import container_visibility_problems


def _spec(trace, base_config, cfg_json=None, resource=None):
    return SimpleNamespace(
        input=SimpleNamespace(trace=str(trace)),
        flux=SimpleNamespace(base_config=str(base_config), base_config_json=cfg_json, resource_file=resource),
    )


def test_inputs_under_the_mounted_roots_pass(tmp_path):
    ws, camp = tmp_path / "ws", tmp_path / "ws" / "runs" / "c"
    (ws / "inputs").mkdir(parents=True)
    camp.mkdir(parents=True)
    (ws / "container-installs" / "flux-core").mkdir(parents=True)
    spec = _spec(ws / "inputs" / "t.csv", ws / "inputs" / "b.toml")
    assert container_visibility_problems(spec, camp, ws, ws / "container-installs",
                                         {"FAKETIME_LIB": str(ws / "lib.so")}) == []


def test_outside_paths_and_escaping_symlinks_are_reported(tmp_path):
    ws, other, camp = tmp_path / "ws", tmp_path / "other", tmp_path / "ws" / "runs" / "c"
    (ws / "inputs").mkdir(parents=True)
    other.mkdir()
    camp.mkdir(parents=True)
    (ws / "inputs" / "link.csv").symlink_to(other / "t.csv")       # symlink out of the mount
    ci = ws / "container-installs"
    ci.mkdir()
    (other / "prefix").mkdir()
    (ci / "flux-core").symlink_to(other / "prefix")
    spec = _spec(ws / "inputs" / "link.csv", other / "b.toml")
    probs = container_visibility_problems(spec, camp, ws, ci,
                                          {"FAKETIME_LIB": str(other / "lib.so"),
                                           "FLUX_FICTION_CONTAINER_PYTHONPATH": "%s:%s" % (ws / "src", other / "src")})
    text = "\n".join(probs)
    assert "input.trace" in text and "flux.base_config" in text
    assert "worker_env.FAKETIME_LIB" in text and "worker_env.FLUX_FICTION_CONTAINER_PYTHONPATH" in text
    assert "fall back to the image's flux-core" in text
    assert len(probs) == 5
