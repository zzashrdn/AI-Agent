from monitor.redact import redact


def test_masks_email():
    out = redact("alert sent to jane.doe@example.com today")
    assert "jane.doe@example.com" not in out and "<EMAIL>" in out


def test_masks_ip_address():
    out = redact("connection to 10.12.3.45 refused")
    assert "10.12.3.45" not in out and "<IP>" in out


def test_masks_credentials_in_urls():
    out = redact("postgres://admin:hunter2@db.internal:5432/sales")
    assert "hunter2" not in out and "<CREDENTIALS>" in out


def test_masks_password_assignments():
    assert "hunter2" not in redact("login failed, password=hunter2")


def test_masks_authorization_header():
    assert "abc123secret" not in redact("Authorization: Bearer abc123secret")


def test_masks_long_tokens():
    token = "A1" * 20
    assert token not in redact(f"key was {token} at the time")


def test_leaves_the_useful_error_text_alone():
    line = "HTTPError: 503 Server Error: Service Unavailable for url: http://mock-source:9000/orders?limit=50"
    assert redact(line) == line


def test_ordinary_words_are_not_treated_as_secrets():
    text = "Read timed out. token expired for this run"
    assert redact(text) == text


def test_client_specific_patterns():
    out = redact("project prj-4821 failed", {"extra_patterns": [r"prj-\d+"]})
    assert "prj-4821" not in out and "<REDACTED>" in out


def test_redaction_can_be_switched_off():
    text = "user a@b.com from 10.0.0.1"
    assert redact(text, {"redact": False}) == text
