import typescript from "@rollup/plugin-typescript";

export default {
  input: "index.ts",
  output: [
    {
      file: "dist/index.cjs",
      format: "cjs",
      sourcemap: true,
    },
    {
      file: "dist/index.mjs",
      format: "es",
      sourcemap: true,
    },
  ],
  plugins: [
    typescript({
      tsconfig: "./tsconfig.json",
      declaration: true,
      declarationDir: "dist",
      rootDir: ".",
      include: ["index.ts"],
      exclude: ["**/*.test.ts", "**/*.test.*", "node_modules"],
    }),
  ],
  external: [],
};
