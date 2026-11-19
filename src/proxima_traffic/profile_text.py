"""Shared text preparation for profile previews and Telegram requests."""


def normalize_profile_about(value: str) -> str:
    # Telegram's own TDLib set_bio replaces newlines with spaces. Show exactly
    # that single-line value in the preview, before asking the operator to save.
    return value.replace("\r\n", "\n").replace("\r", "\n").replace("\n", " ").replace(
        "\t", " "
    ).strip()


def validate_profile_about(value: str) -> str:
    normalized = normalize_profile_about(value)
    if len(normalized) > 70:
        raise ValueError("описание Telegram не должно быть длиннее 70 символов")
    if any(ord(character) < 32 or ord(character) == 127 for character in normalized):
        raise ValueError("описание содержит недопустимые управляющие символы")
    return normalized
