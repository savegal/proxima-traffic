"""The same chat status in catalogs, search results and list contents."""

from proxima_traffic.models import Target


def target_status_icon(target: Target) -> str:
    if target.quality_status == "bad":
        return "×"
    if not target.approved_by_operator:
        return "Ⅱ"
    return "!" if target.last_error_code else "●"


def target_status_text(target: Target) -> str:
    if target.quality_status == "bad":
        return "исключён"
    status = "включён" if target.approved_by_operator else "выключен"
    return status + (" · есть ошибка" if target.last_error_code else "")
