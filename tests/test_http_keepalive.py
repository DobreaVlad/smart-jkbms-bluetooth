import asyncio
import http.client
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"smart-jkbms-bluetooth"/"ble"))
import bridge
from control import ControlService


class TelemetryTransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.token=patch.dict(os.environ,{"BLE_BRIDGE_TOKEN":"integration-test-token"})
        self.token.start()
        self.svc=ControlService(lambda:{},lambda _:[])
        self.accepted=[]
        self.svc.mqtt_sink=Mock()
        self.svc.mqtt_sink.ingest.side_effect=lambda data: self.accepted.append(data) is None
        self.svc.dispatch=unittest.mock.AsyncMock(return_value=(202,{"test":True}))
        self.server=await asyncio.start_server(self.svc.handle,"127.0.0.1",0)
        self.port=self.server.sockets[0].getsockname()[1]

    async def asyncTearDown(self):
        self.server.close()
        await self.server.wait_closed()
        self.token.stop()

    async def send(self, reader, writer, data, path="/mqtt", keep=True, auth=True):
        body=json.dumps(data).encode()
        key="integration-test-token" if auth else "wrong"
        conn="keep-alive" if keep else "close"
        writer.write(
            (f"POST {path} HTTP/1.1\r\nHost: localhost\r\n"
             f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
             f"X-BLE-Bridge-Token: {key}\r\nConnection: {conn}\r\n\r\n").encode()+body
        )
        await writer.drain()
        header=(await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"),1)).decode()
        size=int(next(l.split(": ",1)[1] for l in header.splitlines() if l.startswith("Content-Length: ")))
        await asyncio.wait_for(reader.readexactly(size),1)
        return header

    async def test_mqtt_two_banks_and_alarm_on_one_connection(self):
        r,w=await asyncio.open_connection("127.0.0.1",self.port)
        try:
            events=[{"address":"00:00:00:00:00:01","kind":"telemetry","alarm":0},
                    {"address":"00:00:00:00:00:02","kind":"telemetry","alarm":0},
                    {"address":"00:00:00:00:00:01","kind":"telemetry","alarm":1}]
            for e in events:
                h=await self.send(r,w,e)
                self.assertIn("202 Accepted",h)
                self.assertIn("Connection: keep-alive",h)
                self.assertEqual(self.accepted[-1],e)
            self.assertEqual(self.accepted,events)
            self.svc.dispatch.assert_not_awaited()
        finally:
            w.close()
            await w.wait_closed()

    async def test_control_closes_even_if_client_requests_keepalive(self):
        r,w=await asyncio.open_connection("127.0.0.1",self.port)
        try:
            h=await self.send(r,w,{"action":"mock_control"},path="/control")
            self.assertIn("Connection: close",h)
            self.assertEqual(await asyncio.wait_for(r.read(),1),b"")
            self.svc.dispatch.assert_awaited_once()
            self.assertEqual(self.accepted,[])
        finally:
            w.close()
            await w.wait_closed()

    async def test_unauthorized_request_closes_and_new_connection_recovers(self):
        r,w=await asyncio.open_connection("127.0.0.1",self.port)
        h=await self.send(r,w,{},auth=False)
        self.assertIn("401 Unauthorized",h)
        self.assertIn("Connection: close",h)
        w.close()
        await w.wait_closed()
        r,w=await asyncio.open_connection("127.0.0.1",self.port)
        try:
            h=await self.send(r,w,{"kind":"frame"},keep=False)
            self.assertIn("202 Accepted",h)
            self.assertIn("Connection: close",h)
            self.assertEqual(self.accepted,[{"kind":"frame"}])
        finally:
            w.close()
            await w.wait_closed()


class BridgeTransportTests(unittest.TestCase):
    def setUp(self):
        self.p=patch.object(bridge,"_EVENT_HTTP",threading_local())
        self.p.start()

    def tearDown(self):
        self.p.stop()

    def test_reuses_connection_and_never_replays_failed_post(self):
        connection=Mock()
        response=connection.getresponse.return_value
        response.status=202
        with patch.object(bridge.http.client,"HTTPConnection",return_value=connection) as create:
            self.assertEqual(bridge._post_local_event(b"{}",{}),202)
            self.assertEqual(bridge._post_local_event(b"{}",{}),202)
            self.assertEqual(create.call_count,1)
            connection.getresponse.side_effect=http.client.RemoteDisconnected()
            with self.assertRaises(http.client.RemoteDisconnected):
                bridge._post_local_event(b"{}",{})
            self.assertEqual(connection.request.call_count,3)
            connection.close.assert_called_once()
            connection.getresponse.side_effect=None
            self.assertEqual(bridge._post_local_event(b"{}",{}),202)
            self.assertEqual(create.call_count,2)


def threading_local():
    import threading
    return threading.local()
