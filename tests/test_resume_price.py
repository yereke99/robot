from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import respx

from goszakup import flow, tumar
from goszakup.client import GoszakupClient
from goszakup.state import StateStore


BASE = "https://portal.test"
FOREIGN = "https://other.test"
ANN = "100"
APP = "200"
PRICE = f"/ru/application/priceoffers/{ANN}/{APP}"
DOCS = f"/ru/application/docs/{ANN}/{APP}"
TECH = f"/ru/application/show_doc/{ANN}/{APP}/3334"


def _price_page(public_key: str = "CURRENT", *, lp: int = 400) -> str:
    return ('<script>current_method = "priceoffers"</script>'
            f'<input type="hidden" id="public_key" value="{public_key}">'
            f'<input class="offer_gamma" app_lot_id="300" buy_lot_point_id="{lp}">')


def _configure_gamma(client):
    provider = SimpleNamespace(
        _autofill=lambda _: True,
        version="2.0.0.0",
        encrypt_offer_price=AsyncMock(return_value=tumar.EncryptResult("ENC", "KEY", "INFO", "SIGN")),
    )
    for method in ("add_encrypt", "save_gamma_signs", "priceoffers_next_gamma"):
        setattr(client, method, AsyncMock(return_value=httpx.Response(200, json={"status": "ok"})))
    client.public_application = AsyncMock()
    return provider


def _register_encryption_info(router):
    return router.post(f"{BASE}/ru/application/ajax_get_encr_info/{ANN}/{APP}").respond(
        200, json={"info": "5_400;100;70;", "salt": "CURRENT-SALT", "sign": "SIGN"},
    )


@pytest.mark.parametrize("proof", ["same", "missing_key", "wrong_app", "foreign_origin"])
async def test_resuming_from_discovery_reuses_only_an_authenticated_price_page(proof, tmp_path):
    async with respx.mock(assert_all_called=False) as router:
        wrong_app = f"/ru/application/priceoffers/{ANN}/201"
        target = {"wrong_app": wrong_app, "foreign_origin": FOREIGN + PRICE}.get(proof, PRICE)
        router.get(BASE + TECH).respond(302, headers={"location": target})
        router.get(BASE + DOCS).respond(200, html="<html></html>")
        current_price = router.get(BASE + PRICE)
        if proof == "missing_key":
            current_price.mock(side_effect=[
                httpx.Response(200, html=_price_page("")),
                httpx.Response(200, html=_price_page()),
            ])
        else:
            current_price.respond(200, html=_price_page())
        if proof == "wrong_app":
            router.get(BASE + wrong_app).respond(200, html=_price_page("WRONG", lp=900))
        if proof == "foreign_origin":
            router.get(FOREIGN + PRICE).respond(200, html=_price_page("WRONG", lp=900))
        encr_info = _register_encryption_info(router)

        async with GoszakupClient(base_url=BASE, ci_session="current-session") as client:
            provider = _configure_gamma(client)
            client.create_application = AsyncMock(return_value=APP)
            client.add_lots = AsyncMock()
            client.lots_next = AsyncMock()
            params = flow.AtagosBidParams(
                announce_id=ANN, tender_lot_ids=[1], dry_run=True, early_app_lots=False,
                doc_plan=[], tumar=provider, planned_price_ratio=0.80,
                signer=SimpleNamespace(sign_text_with_tsa=AsyncMock(return_value="CMS")),
            )
            state = await flow.submit_bid(
                params=params, ci_session="current-session", gz_client=client, pre_t0_poll=False,
                company={"subject_address": "address", "iik": "account"},
                beneficiary=None, state_store=StateStore(tmp_path),
            )

            assert state.step == "dry_run_complete"
            assert current_price.call_count == (2 if proof == "missing_key" else 1)
            assert encr_info.call_count == 1
            info = provider.encrypt_offer_price.await_args.args[0]
            assert (info.public_key, info.salt, info.bidding_price) == ("CURRENT", "CURRENT-SALT", 80.0)
            client.public_application.assert_not_awaited()


async def test_resume_price_page_is_refetched_if_session_cookies_change():
    async with respx.mock(assert_all_called=False) as router:
        router.get(BASE + TECH).respond(302, headers={"location": PRICE})
        current_price = router.get(BASE + PRICE).mock(side_effect=[
            httpx.Response(200, html=_price_page("PREVIOUS")),
            httpx.Response(200, html=_price_page()),
        ])
        _register_encryption_info(router)
        async with GoszakupClient(base_url=BASE, ci_session="previous-session") as client:
            provider = _configure_gamma(client)
            params = flow.AtagosBidParams(announce_id=ANN, tender_lot_ids=[1], tumar=provider, doc_plan=[])
            with pytest.raises(flow.AlreadyAtPriceStage) as detected:
                await flow._discover_app_lots(client, params, APP)
            assert detected.value.fetched_page is not None

            client.adopt_ci_session("current-session")
            signer = SimpleNamespace(sign_xml_batch=AsyncMock(return_value={400: "CMS"}))
            async with AsyncExitStack() as stack:
                await flow._gamma_price(
                    client, signer, params, APP, stack, fetched_price_page=detected.value.fetched_page,
                )

            assert current_price.call_count == 2
            assert provider.encrypt_offer_price.await_args.args[0].public_key == "CURRENT"


@pytest.mark.parametrize("outcome", ["ready", "in_flight", "rotated", "expired", "failed_docs"])
async def test_scheduled_resume_hands_over_only_a_fresh_price_read(outcome, tmp_path, monkeypatch):
    monkeypatch.setattr(flow, "_PRICE_READ_DELAY_S", 0)
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()
    probe_cancelled = asyncio.Event()
    normal_read_cancelled = asyncio.Event()
    normal_reads = 0

    async def early_read(path):
        assert path == PRICE
        probe_started.set()
        try:
            await release_probe.wait()
        except asyncio.CancelledError:
            probe_cancelled.set()
            raise
        return httpx.Response(
            200, html=_price_page("EARLY"), request=httpx.Request("GET", BASE + PRICE),
        )

    async def normal_read(_request):
        nonlocal normal_reads
        normal_reads += 1
        if outcome == "in_flight":
            release_probe.set()
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                normal_read_cancelled.set()
                raise
        return httpx.Response(200, html=_price_page())

    async def finish_docs(_ann, _app):
        await asyncio.wait_for(probe_started.wait(), 1)
        if outcome == "failed_docs":
            raise httpx.ReadError("docs confirmation failed")
        return httpx.Response(200, json={"status": "ok"})

    async with respx.mock(assert_all_called=False) as router, AsyncExitStack() as stack:
        router.get(BASE + TECH).respond(200, html='<input data-app-lot-id="300">')
        router.get(BASE + DOCS).respond(200, html="<html></html>")
        router.get(BASE + PRICE).mock(side_effect=normal_read)
        encr_info = _register_encryption_info(router)
        client = await stack.enter_async_context(GoszakupClient(base_url=BASE, ci_session="session"))
        prepared_price = flow.PreparedPricePage()
        stack.push_async_callback(prepared_price.aclose)
        provider = _configure_gamma(client)
        client.create_application = AsyncMock(return_value=APP)
        client.add_lots = AsyncMock()
        client.lots_next = AsyncMock()
        client.docs_next = AsyncMock(side_effect=finish_docs)
        client.peek = AsyncMock(side_effect=early_read)

        options = dict(
            announce_id=ANN, tender_lot_ids=[1], dry_run=True, early_app_lots=False,
            doc_plan=[], tumar=provider, planned_price_ratio=0.80,
            signer=SimpleNamespace(sign_text_with_tsa=AsyncMock(return_value="CMS")),
        )
        common = dict(
            ci_session="session", gz_client=client, pre_t0_poll=False,
            company={"subject_address": "address", "iik": "account"},
            beneficiary=None, state_store=StateStore(tmp_path), prepared_price=prepared_price,
        )
        prepare = flow.submit_bid(params=flow.AtagosBidParams(stop_after_docs=True, **options), **common)
        if outcome == "failed_docs":
            with pytest.raises(httpx.ReadError, match="docs confirmation failed"):
                await prepare
            assert probe_cancelled.is_set()
            assert prepared_price._watch is None
            assert encr_info.call_count == 0
            provider.encrypt_offer_price.assert_not_awaited()
            return

        assert (await prepare).step == "docs_ready"
        assert encr_info.call_count == 0
        provider.encrypt_offer_price.assert_not_awaited()
        client.add_encrypt.assert_not_awaited()
        client.public_application.assert_not_awaited()

        if outcome != "in_flight":
            release_probe.set()
            assert await asyncio.wait_for(prepared_price._watch.early(), 1) is not None
        if outcome == "rotated":
            client.adopt_ci_session("new-session")
        elif outcome == "expired":
            monkeypatch.setattr(flow, "_PREPARED_PRICE_MAX_AGE_S", -1)

        state = await asyncio.wait_for(
            flow.submit_bid(params=flow.AtagosBidParams(resume_app_id=APP, **options), **common), 1,
        )

        assert state.step == "dry_run_complete"
        assert prepared_price._watch is None
        assert encr_info.call_count == 1
        assert normal_reads == (0 if outcome == "ready" else 1)
        assert normal_read_cancelled.is_set() == (outcome == "in_flight")
        expected_key = "EARLY" if outcome in ("ready", "in_flight") else "CURRENT"
        assert provider.encrypt_offer_price.await_args.args[0].public_key == expected_key
