// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// The application clock defined by task/interfaces/deploy.md.
const { readFileSync } = require("node:fs");

exports.read = function read() {
    let offset = 0n;
    const path = process.env.F1D5_WALL_SOURCE;
    if (path) {
        const raw = readFileSync(path, "utf8");
        offset = BigInt(raw);
        if (String(offset) !== raw || offset < -200000000n || offset > 200000000n) {
            throw new Error("invalid F1D5_WALL_SOURCE offset");
        }
    }
    return [BigInt(Date.now()) * 1000000n + offset, process.hrtime.bigint()];
};
