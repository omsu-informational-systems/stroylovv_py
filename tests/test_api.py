from fastapi.testclient import TestClient
import pytest

from src.main import app


@pytest.fixture(scope="module")
def client() -> TestClient:
    return TestClient(app)


class TestHealthEndpoint:
    def test_health_response_and_security(self, client: TestClient) -> None:
        response = client.get("/health")
        assert response.status_code == 200
        assert "application/json" in response.headers["content-type"]

        data = response.json()
        assert data["status"] in ("UP", "DEGRADED")
        assert isinstance(data["service"], str)
        assert isinstance(data["version"], str)
        assert isinstance(data["components"], dict)

        text = response.text.lower()
        assert "traceback" not in text
        assert "password" not in text
        assert "secret" not in text


class TestMarketEndpoint:
    def test_process_candle_valid_payload(self, client: TestClient) -> None:
        payload = {
            "ticker": "T",
            "timestamp": "2026-10-14T10:00:00Z",
            "open": 270.0,
            "high": 272.0,
            "low": 269.0,
            "close": 271.0,
            "volume": 250000.0,
            "interval": "1m",
        }
        response = client.post("/market/candles", json=payload)
        assert response.status_code == 200
        data = response.json()
        assert data["ticker"] == "T"
        assert data["signal"] in ["BUY", "SELL", "HOLD"]

    @pytest.mark.parametrize(
        "bad_payload",
        [
            # Отрицательная цена
            {
                "ticker": "GAZP",
                "timestamp": "2026-10-14T10:00:00Z",
                "open": -10.0,
                "high": 110.0,
                "low": 104.0,
                "close": 108.0,
                "volume": 250000.0,
                "interval": "1d",
            },
            # high < low
            {
                "ticker": "GAZP",
                "timestamp": "2026-10-14T10:00:00Z",
                "open": 105.0,
                "high": 100.0,
                "low": 104.0,
                "close": 103.0,
                "volume": 250000.0,
                "interval": "1d",
            },
            # Отрицательный объём
            {
                "ticker": "GAZP",
                "timestamp": "2026-10-14T10:00:00Z",
                "open": 105.0,
                "high": 110.0,
                "low": 104.0,
                "close": 108.0,
                "volume": -5.0,
                "interval": "1d",
            },
            # Отсутствуют обязательные поля
            {"ticker": "GAZP"},
        ],
    )
    def test_negative_invalid_candle_payloads_return_422(
        self, client: TestClient, bad_payload: dict
    ) -> None:
        response = client.post("/market/candles", json=bad_payload)
        assert response.status_code in (400, 422)
