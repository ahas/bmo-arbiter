// The circle a node wears where it has no picture: its name's first letter or digit, in a colour its key keeps.

const AVATAR_TONES: readonly string[] = [
  "bg-red-700",
  "bg-orange-700",
  "bg-yellow-700",
  "bg-green-700",
  "bg-teal-700",
  "bg-blue-700",
  "bg-violet-700",
  "bg-pink-700",
  "bg-slate-600"
];

function tone(key: string): string {
  let hash = 0;

  for (const character of key.toLowerCase()) {
    hash = (hash * 31 + character.codePointAt(0)!) % 1_000_003;
  }

  return AVATAR_TONES[hash % AVATAR_TONES.length]!;
}

export function identityMark(key: string, name: string): { text: string; class: string; ui: { fallback: string }; alt: string } {
  const initial = [...name].find((character) => /[\p{Letter}\p{Number}]/u.test(character))?.toUpperCase() ?? "?";

  return { text: initial, class: `${tone(key)} text-white`, ui: { fallback: "text-inherit" }, alt: name };
}
