/** Frontend SSE decoder. */
export type SseFrame = { data: string; id?: string; event?: string };

export class SseParser {
  #line = "";
  #data: string[] = [];
  #id: string | undefined;
  #event: string | undefined;
  #skipLf = false;
  #started = false;
  readonly maxFrameChars = 16 * 1024 * 1024;
  #size = 0;

  push(piece: string): SseFrame[] {
    const frames: SseFrame[] = [];
    if (!this.#started && piece.length) {
      this.#started = true;
      if (piece.startsWith("\uFEFF")) piece = piece.slice(1);
    }
    // Append whole line fragments; a long JSON line must not allocate a
    // chain of concatenated strings for every character in the payload.
    for (const [part] of piece.matchAll(/[^\r\n]+|[\r\n]/g)) {
      if (this.#skipLf) {
        this.#skipLf = false;
        if (part === "\n") continue;
      }
      if (part === "\r" || part === "\n") {
        this.#skipLf = part === "\r";
        const line = this.#line;
        this.#line = "";
        if (line === "") {
          if (this.#data.length) frames.push({ data: this.#data.join("\n"), id: this.#id, event: this.#event });
          this.#data = [];
          this.#event = undefined;
          this.#size = 0;
        } else if (!line.startsWith(":")) {
          const colon = line.indexOf(":");
          const field = colon < 0 ? line : line.slice(0, colon);
          let value = colon < 0 ? "" : line.slice(colon + 1);
          if (value.startsWith(" ")) value = value.slice(1);
          if (field === "data") this.#data.push(value);
          else if (field === "id" && !value.includes("\0")) this.#id = value;
          else if (field === "event") this.#event = value;
        }
      } else {
        // Count Unicode code points, not UTF-16 code units.
        for (const _ of part) {
          if (++this.#size > this.maxFrameChars) throw new Error("SSE frame exceeds the size limit");
        }
        this.#line += part;
      }
    }
    return frames;
  }
}
