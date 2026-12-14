from src.validate.quality_checks import build_checks, evaluate


def test_max_value_passes_under_threshold():
    assert evaluate({'max_value': 10.0}, 5.0) is True


def test_max_value_fails_over_threshold():
    assert evaluate({'max_value': 10.0}, 15.0) is False


def test_max_value_treats_null_as_zero():
    assert evaluate({'max_value': 10.0}, None) is True


def test_expected_value_passes():
    assert evaluate({'expected_value': 0}, 0) is True


def test_expected_value_fails():
    assert evaluate({'expected_value': 0}, 5) is False


def test_min_value_passes():
    assert evaluate({'min_value': 1}, 100) is True


def test_min_value_fails_on_empty():
    assert evaluate({'min_value': 1}, 0) is False


def test_min_value_fails_on_null():
    assert evaluate({'min_value': 1}, None) is False


def test_thresholds_come_from_the_environment(monkeypatch):
    monkeypatch.setenv('MIN_EXPECTED_ROWS', '42')
    monkeypatch.setenv('MAX_QUARANTINE_PCT', '2.5')
    checks = {c['name']: c for c in build_checks()}
    assert checks['bronze_row_count_at_least_expected']['min_value'] == 42
    assert checks['quarantine_rate_within_limit']['max_value'] == 2.5


def test_every_check_has_a_rule_and_a_severity():
    for check in build_checks():
        assert check['severity'] in ('error', 'warning')
        assert any(k in check for k in ('expected_value', 'max_value', 'min_value'))
