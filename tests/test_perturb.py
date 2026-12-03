from triage_lab.telemetry.perturb import perturb
from triage_lab.telemetry.synth import gen_s01


def test_perturb_is_deterministic_and_keeps_first_sample():
    s = gen_s01()
    a, b = perturb(s, 0.25, 0.3, seed=7), perturb(s, 0.25, 0.3, seed=7)
    assert a.samples == b.samples
    assert a.samples[0]["t_s"] == 0 and len(a.samples) < len(s.samples)
    assert all(v >= 0 for row in a.samples for k, v in row.items() if k != "t_s")


def test_zero_perturbation_is_identity():
    s = gen_s01()
    assert perturb(s).samples == s.samples
