export function position(s, now, offset = 0) {
  return Math.max(
    0,
    s.pos + offset + (s.play ? (Math.max(0, now - s.at) * s.speed) / 1000 : 0),
  );
}
export function correction(error, speed) {
  const e = Math.abs(error);
  return {
    seek: e > 1,
    rate:
      speed *
      (1 +
        (e <= 0.08 || e > 1
          ? 0
          : Math.sign(error) * (e <= 0.25 ? 0.025 : 0.08))),
  };
}
// A majority of the last agreed roster is required, including the successor.
export function successor(roster, alive, epoch) {
  const voters = [...new Set(roster)].filter((id) => alive.includes(id)).sort();
  return voters.length > new Set(roster).size / 2
    ? { leader: voters[0], epoch: epoch + 1 }
    : null;
}
