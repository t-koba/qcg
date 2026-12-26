import { expect, it } from "vitest";
import { SseParser } from "./sse";

it("dispatches complete events and retains a partial line for the next chunk", () => {
  const parser = new SseParser();
  expect(parser.push("data: one\n\ndata: two\n\ndata: thr").map(frame => frame.data))
    .toEqual(["one", "two"]);
  expect(parser.push("ee\n\n").map(frame => frame.data)).toEqual(["three"]);
});

it("preserves whitespace, empty data, BOM and split CRLF at every boundary", () => {
  const input = "\uFEFFid: 8\r\n: keep-alive\r\n\r\ndata:  first\r\ndata: second\r\n\r\ndata:\r\r";
  for (let split = 0; split <= input.length; split++) {
    const parser = new SseParser();
    expect([...parser.push(input.slice(0, split)), ...parser.push(input.slice(split))])
      .toEqual([{id: "8", data: " first\nsecond", event: undefined}, {id: "8", data: "", event: undefined}]);
  }
});

import fixtures from '../../../../scripts/fixtures/sse.json';
it('frontend SSE conformance fixtures preserve every byte split', () => {
  for (const fixture of fixtures) {
    const bytes = fixture.wire_hex ? Uint8Array.from(fixture.wire_hex.match(/../g)!, byte => parseInt(byte, 16)) : new TextEncoder().encode(fixture.wire);
    for (let split = 1; split < bytes.length; split++) {
      const parser = new SseParser();
      const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
      const frames = [...parser.push(decoder.decode(bytes.slice(0, split), {stream:true})), ...parser.push(decoder.decode(bytes.slice(split), {stream:true}))];
      // Raw WHATWG conformance: an empty `data:` or bare `data` line dispatches
      // `""`; a dispatch with no data field dispatches nothing. The public
      // projection below parses only non-empty data strings as JSON.
      if ("raw_frames" in fixture) {
        expect(frames.map((frame) => frame.data)).toEqual(fixture.raw_frames);
      }
      expect(frames.filter(frame => frame.data).map(frame => JSON.parse(frame.data))).toEqual(fixture.payloads);
    }
  }
});
