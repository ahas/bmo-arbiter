const GPU_BRAND_WORDS = new Set(["nvidia", "geforce", "amd", "ati", "radeon", "intel"]);

export function gpuShortName(name: string): string {
  const words = name.replace(/\((?:R|TM)\)/gi, "").split(/\s+/).filter((word) => word !== "");
  let start = 0;

  while (GPU_BRAND_WORDS.has(words[start]?.toLowerCase() ?? "") && words.slice(start + 1).some((word) => /\d/.test(word))) start += 1;

  return words.slice(start).join(" ");
}
