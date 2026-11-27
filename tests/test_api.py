"""Тесты HTTP-клиента на подменённой сессии (без сети)."""

from __future__ import annotations

from typing import Any

import pytest
from curl_cffi.requests import RequestsError
from curl_cffi.requests.exceptions import ImpersonateError

from geolfond.api import AslnClient, make_session, parse_table
from geolfond.errors import ApiError
from geolfond.query import API_URL, DASHBOARD_GUID, USER_AGENT, VIEWER_URL, Filters
from helpers import DEFAULT_ROW, FakeResponse, FakeSession, make_body


def _count_body(total: int) -> dict[str, Any]:
    return {"hasError": False, "result": {"recordCount": total}}


def test_count_uses_limit_one() -> None:
    session = FakeSession(FakeResponse(body=_count_body(24_824)))
    with AslnClient(session=session) as client:
        assert client.count() == 24_824

    call = session.calls[0]
    assert call["url"] == API_URL
    assert call["json"]["RawOlapSettings"]["lazyLoadOptions"]["limit"] == 1
    assert call["timeout"] == 120.0


def test_fetch_parses_cols_and_values(response_body: dict[str, Any]) -> None:
    session = FakeSession(FakeResponse(body=response_body))
    table = AslnClient(session=session).fetch(limit=5)

    assert table.cols[2] == "Лицензия"
    assert table.record_count == 24_824
    assert table.row_count == 5
    assert len(list(table.rows())) == 5


def test_fetch_all_sends_two_requests() -> None:
    rows = [DEFAULT_ROW, {**DEFAULT_ROW, "Лицензия": "КРР022423НП"}]
    session = FakeSession(FakeResponse(body=_count_body(2)), FakeResponse(body=make_body(rows)))

    table = AslnClient(session=session).fetch_all()

    limits = [call["json"]["RawOlapSettings"]["lazyLoadOptions"]["limit"] for call in session.calls]
    assert limits == [1, 2]
    assert table.row_count == 2
    assert table.record_count == 2


def test_fetch_all_passes_filters() -> None:
    rows = [DEFAULT_ROW]
    session = FakeSession(FakeResponse(body=_count_body(1)), FakeResponse(body=make_body(rows)))
    filters = Filters(registry_section=("УВС",), authority_level=(), status=())

    AslnClient(session=session).fetch_all(filters)

    items = session.calls[0]["json"]["RawOlapSettings"]["measureGroup"]["filters"][0]
    assert [item["attributeId"] for item in items] == ["lic_lc_cat_type_abr"]


def test_fetch_all_reports_truncated_response() -> None:
    session = FakeSession(
        FakeResponse(body=_count_body(5)),
        FakeResponse(body=make_body([DEFAULT_ROW, DEFAULT_ROW])),
    )
    with pytest.raises(ApiError, match="получено 2 строк из 5"):
        AslnClient(session=session).fetch_all()


def test_has_error_with_http_200() -> None:
    body = {
        "hasError": True,
        "errorType": "Visiology.VA.Tools.Functional.Error",
        "errorMessage": 'Dimension "NoSuchDimension" not found',
    }
    session = FakeSession(FakeResponse(body=body))
    with pytest.raises(ApiError, match="NoSuchDimension") as error:
        AslnClient(session=session).count()
    assert error.value.status == 200


def test_http_500_with_json_body() -> None:
    body = {"errorMessage": "Value cannot be null. (Parameter 'lazyLoadOptions')"}
    session = FakeSession(FakeResponse(status_code=500, body=body))
    with pytest.raises(ApiError, match="lazyLoadOptions") as error:
        AslnClient(session=session).count()
    assert error.value.status == 500


def test_non_json_response() -> None:
    session = FakeSession(FakeResponse(status_code=200, body=None))
    with pytest.raises(ApiError, match="не является JSON"):
        AslnClient(session=session).count()


def test_retries_after_timeout_and_503(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("geolfond.api.time.sleep", lambda _seconds: None)
    session = FakeSession(
        RequestsError("timeout"),
        FakeResponse(status_code=503, body=None),
        FakeResponse(body=_count_body(7)),
    )

    with AslnClient(session=session) as client:
        assert client.count() == 7
    assert len(session.calls) == 3


def test_retries_exhausted(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("geolfond.api.time.sleep", lambda _seconds: None)
    session = FakeSession(RequestsError("раз"), RequestsError("два"))

    with pytest.raises(ApiError, match="не удался за 2 попытки"):
        AslnClient(session=session, retries=2).count()


def test_api_error_is_not_retried() -> None:
    session = FakeSession(FakeResponse(body={"hasError": True, "errorMessage": "boom"}))
    with pytest.raises(ApiError, match="boom"):
        AslnClient(session=session).count()
    assert len(session.calls) == 1


def test_session_settings_applied() -> None:
    session = FakeSession()
    AslnClient(
        session=session,
        verify=False,
        proxy="socks5h://127.0.0.1:1080",
    )
    assert session.verify is False
    assert session.proxies == {
        "http": "socks5h://127.0.0.1:1080",
        "https": "socks5h://127.0.0.1:1080",
    }
    assert session.headers["authorization"] == "Bearer NoAuth"


@pytest.mark.parametrize(
    ("kwargs", "message"), [({"retries": 0}, "retries"), ({"timeout": 0}, "timeout")]
)
def test_invalid_settings(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        AslnClient(**kwargs)


def test_parse_table_rejects_column_mismatch() -> None:
    body = {"result": {"recordCount": 1, "data": {"cols": [["a"], ["b"]], "values": [["1"]]}}}
    with pytest.raises(ApiError, match="массивов значений"):
        parse_table(body)


def test_parse_table_rejects_uneven_columns() -> None:
    body = {
        "result": {
            "recordCount": 2,
            "data": {"cols": [["a"], ["b"]], "values": [["1", "2"], ["3"]]},
        }
    }
    with pytest.raises(ApiError, match="разной длины"):
        parse_table(body)


def test_parse_table_rejects_unexpected_structure() -> None:
    with pytest.raises(ApiError, match="структура ответа"):
        parse_table({"result": {"data": {}}})


def test_make_session_uses_browser_impersonation() -> None:
    session = make_session("chrome")
    try:
        assert session.impersonate == "chrome"
    finally:
        session.close()


def test_client_sets_referer_and_browser_headers() -> None:
    session = FakeSession()
    AslnClient(session=session, impersonate=None)

    assert session.headers["user-agent"] == USER_AGENT
    assert session.headers["referer"].startswith(VIEWER_URL)
    assert DASHBOARD_GUID in session.headers["referer"]
    assert session.headers["authorization"] == "Bearer NoAuth"


def test_client_does_not_override_impersonated_user_agent() -> None:
    """При имперсонации user-agent задаёт curl_cffi: свой заголовок сломал бы отпечаток."""
    session = FakeSession()
    AslnClient(session=session, impersonate="chrome")

    assert "user-agent" not in session.headers
    assert session.headers["referer"].startswith(VIEWER_URL)


def test_unknown_impersonate_profile_is_not_retried() -> None:
    session = FakeSession(ImpersonateError("Impersonating nonsense is not supported"))

    with pytest.raises(ApiError, match="не поддерживается"):
        AslnClient(session=session, impersonate="nonsense", retries=3).count()
    assert len(session.calls) == 1


def test_fetch_dashboard_returns_result() -> None:
    body = {"hasError": False, "result": {"name": "АСЛН_Действующие лицензии"}}
    session = FakeSession(FakeResponse(body=body))

    with AslnClient(session=session) as client:
        assert client.fetch_dashboard()["name"] == "АСЛН_Действующие лицензии"

    assert session.calls[0]["json"] == {
        "QueryType": "GetDashboardAggregateRoot+Query",
        "DashboardGuid": DASHBOARD_GUID,
    }


def test_fetch_dashboard_requires_result() -> None:
    session = FakeSession(FakeResponse(body={"hasError": False}))

    with pytest.raises(ApiError, match="нет result"):
        AslnClient(session=session).fetch_dashboard()

