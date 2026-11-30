import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// The app is built once and placed in ../site next to the data/ folder the pipeline writes daily.
// base "./" keeps every path relative, so it works under https://<user>.github.io/<repo>/.
// emptyOutDir false: never wipe site/ (it holds days/, data/ and archive.html from the pipeline).
export default defineConfig({
  plugins: [react()],
  base: "./",
  build: { outDir: "../site", emptyOutDir: false, assetsDir: "assets" },
  server: { fs: { allow: [".."] } },
});
