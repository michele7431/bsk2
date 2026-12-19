import WordsNinja from "wordsninja";
const splitter = new WordsNinja();
splitter.addWords(["felicia","bridges","lilliam","morello","elise","alexander","adrienne","christense","christensen"]);
for (const [input, expected] of [["Feliciabridges","Felicia Bridges"],["Lilliammorello","Lilliam Morello"],["Elisealexander","Elise Alexander"],["adriennechristense","Adrienne Christense"]]) {
  const actual = splitter.splitSentence(input,{camelCaseSplitter:true,capitalizeFirstLetter:true,joinWords:true});
  if (actual !== expected) throw new Error(input+" => "+actual+"; expected "+expected);
}
console.log("WordsNinja display-name segmentation tests passed.");
