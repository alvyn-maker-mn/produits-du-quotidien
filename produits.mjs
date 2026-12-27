/**
 * Fabrique `produits.json` : des noms de produits de marque et un rayon, tirés de l'export public
 * d'Open Food Facts. Ni valeur nutritionnelle, ni image, ni code-barres.
 *
 *   node produits.mjs [export.csv.gz]
 *
 * Sans fichier, l'export du jour est lu sur leur site (1,6 Go), sans être gardé. Leur API n'est pas faite
 * pour cela : ils demandent de passer par l'export.
 */
import { createReadStream } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { createGunzip } from "node:zlib";

const SOURCE = "https://static.openfoodfacts.org/data/en.openfoodfacts.org.products.csv.gz";
const TARGET = new URL("produits.json", import.meta.url);

/** Nombre de personnes ayant scanné le produit (`unique_scans_n`) : en dessous, il n'est pas courant. */
const MIN_SCANS = 10;
const MAX_LENGTH = 60;

/** Rayon par groupe d'aliments d'Open Food Facts. Le reste va dans « autres ». */
const AISLES = {
  vegetables: "legumes",
  "dressings-and-sauces": "sauces",
  fats: "matieres_grasses",
  "vegetable-margarines": "matieres_grasses",
  "fatty-fish": "proteines",
  "lean-fish": "proteines",
  "fish-and-seafood": "proteines",
  "fish-meat-eggs": "proteines",
  "processed-meat": "proteines",
  "meat-other-than-poultry": "proteines",
  poultry: "proteines",
  offals: "proteines",
  eggs: "proteines",
  "milk-and-yogurt": "laitages",
  cheese: "laitages",
  "dairy-desserts": "laitages",
  fruits: "fruits",
  "dried-fruits": "fruits",
  cereals: "feculents",
  bread: "feculents",
  "breakfast-cereals": "feculents",
  potatoes: "feculents",
  "cereals-and-potatoes": "feculents",
  legumes: "feculents",
  "unsweetened-beverages": "boissons",
  "sweetened-beverages": "boissons",
  "artificially-sweetened-beverages": "boissons",
  "plant-based-milk-substitutes": "boissons",
  "teas-and-herbal-teas-and-coffees": "boissons",
  "waters-and-flavored-waters": "boissons",
  "fruit-juices": "boissons",
  "fruit-nectars": "boissons",
};
/** Pâte de cacahuètes (pour eux, une légumineuse) et chips (une pomme de terre) : pas avec les féculents. */
const APART = /en:(nut-butters|peanut-butters|crisps|salty-snacks)(,|$)/;

// L'alcool, les laits et repas de bébé, les compléments et les substituts de repas ne sont pas proposés :
// leur publicité est encadrée, ou ce n'est pas un aliment du quotidien.
const LEFT_OUT =
  /en:(alcoholic-beverages|baby-foods|baby-milks|dietary-supplements|bodybuilding-supplements|protein-powders|protein-shakes|meal-replacements|non-food-products|pet-foods?|open-beauty-facts)(,|$)|compl[ée]ments? alimentaire/i;
const POWDER = /(^|[ -])(whey|isolate?|gainer|creatine|bcaa)([ -]|$)/i;

/** Les noms viennent de bénévoles de tous les pays : un mot étranger courant trahit un nom non français. */
const FOREIGN =
  /(^|[ '-])(with|and|the|sliced|salt|added|rusks|of|in|for|flavou?r(ed)?|chocolate|milk|cheese|bread|butter|chicken|sugar|free|organic|dark|white|wheat|oats?|oatmeal|drink|water|juice|spread|cream|oil|soy|sweet|dried|strawberry|raspberry|blueberry|almonds?|peanuts?|hazelnuts?|coconut|honey|crunchy|yogurt|whole|sparkling|mit|und|ohne|oder|milch|schokolade|käse|joghurt|geschmack|groß|con|sin|leche|queso|sabor|senza|di|della|alla|latte|naturale|gusto|met|zonder|melk|kaas|smaak|sem|com|leite|bez|med|och|cu|fara)([ '-]|$)|[ßąęłșțăğ]/i;
/** Un code-barres 30 à 37 est attribué en France. Les autres noms doivent montrer qu'ils sont en français. */
const FRENCH_CODE = /^3[0-7]\d{11}$/;
const FRENCH =
  /[éèêçàœ]|(^|[ '-])(de|du|des|au|aux|la|le|les|et|sans|nature|lait|pain|riz|jus|eau|huile|farine|sel|bio|sauce|soupe|fromage|yaourt|biscuits?|noix|fruits?|pommes?|poulet|jambon|thon|saumon|tomates?|chocolat|noir|beurre|miel|vanille|fraise|citron)([ '-]|$)/i;

/** « HERTA KNACKI Saucisses » devient « Herta knacki saucisses » : une ligne en capitales crie. */
const calm = (text) => {
  const letters = text.replace(/[^\p{L}]/gu, "");
  const upper = letters.replace(/[^\p{Lu}]/gu, "").length;
  const quiet = letters.length > 3 && upper > letters.length * 0.6 ? text.toLowerCase() : text;
  return quiet.charAt(0).toUpperCase() + quiet.slice(1);
};
const oneSpace = (text) =>
  text
    .replace(/[\u200B-\u200F\uFEFF]/g, "")
    .replace(/\s+/g, " ")
    .trim();
const UNIT = "(kg|gr?|grammes?|mg|cl|ml|l|litres?)";
/** Un poids, un volume ou un nombre de parts décrit l'emballage, pas le produit. */
const withoutSize = (name) =>
  name
    .replace(
      new RegExp(
        `\\(?(\\d+\\s*[x×]\\s*)?\\d+([.,]\\d+)?\\s*${UNIT}(?!\\p{L})\\.?( e(?!\\p{L}))?\\)?`,
        "giu",
      ),
      " ",
    )
    .replace(/(^|\s)([x×]\s*\d+|\d+\s*[x×])(?=\s|$)/gi, " ");

const plain = (text) =>
  text
    .toLowerCase()
    .replace(/œ/g, "oe")
    .normalize("NFD")
    .replace(/\p{M}/gu, "")
    .replace(/[^a-z0-9%]+/g, " ")
    .trim()
    .split(" ")
    .map((word) => (word.length > 3 ? word.replace(/[sx]$/, "") : word));

/** « Skyr nature 0%, Yoplait » : le nom, puis la marque si le nom ne la porte pas déjà. */
function label(product) {
  const name = calm(
    oneSpace(withoutSize(oneSpace(product.product_name)))
      .replace(/( (de|en|pot|bouteille|bocal|flacon|souple|verre))+$/i, "")
      .replace(/[\s,;:*+(-]+$/, "")
      .replace(/^[\s,;:*+)-]+/, ""),
  );
  const brand = calm(oneSpace(product.brands.split(",")[0]));
  const words = plain(name);
  // Un poids écrit à la place de la marque : la fiche n'est pas propre.
  if (name.length < 3 || brand === "" || oneSpace(withoutSize(brand)) !== brand) return null;
  if (FOREIGN.test(name)) return null;
  const said = plain(brand).every((word) => words.includes(word));
  if (!said && !FRENCH_CODE.test(product.code) && !FRENCH.test(name)) return null;
  const text = said ? name : `${name}, ${brand}`;
  if (text.split("(").length !== text.split(")").length) return null;
  // Un autre alphabet, une adresse ou un signe de mise en page : la fiche n'est pas propre.
  if (text.length > MAX_LENGTH || !/^[\p{Script=Latin}\d ,.'’%&!()+-]+$/u.test(text)) return null;
  return text;
}

async function open(file) {
  if (file) return createReadStream(file);
  const answer = await fetch(SOURCE, { headers: { "User-Agent": "liste-de-courses/1.0" } });
  if (!answer.ok) throw new Error(`Open Food Facts a répondu ${answer.status}`);
  return Readable.fromWeb(answer.body);
}

const source = await open(process.argv[2]);
const unzipped = createGunzip();
source.on("error", (error) => unzipped.destroy(error));
let columns = null;
let read = 0;
const products = [];
for await (const line of createInterface({ input: source.pipe(unzipped) })) {
  if (columns === null) {
    columns = line.split("\t");
    continue;
  }
  read += 1;
  if (!line.includes("en:france")) continue;
  const cells = line.split("\t");
  const product = Object.fromEntries(
    [
      "code",
      "product_name",
      "brands",
      "categories_tags",
      "countries_tags",
      "food_groups",
      "energy-kcal_100g",
      "unique_scans_n",
    ].map((name) => [name, cells[columns.indexOf(name)] ?? ""]),
  );
  if (!/en:france(,|$)/.test(product.countries_tags)) continue;
  if (Number(product.unique_scans_n) >= MIN_SCANS) products.push(product);
}
// Un export coupé donnerait une petite table sans rien dire.
if (read < 3_000_000 || products.length < 20_000) {
  throw new Error(`Export incomplet : ${read} lignes, ${products.length} produits courants.`);
}

const byAisle = new Map();
const seen = new Set();
products.sort((a, b) => b.unique_scans_n - a.unique_scans_n || a.code.localeCompare(b.code));
for (const product of products) {
  const groups = `${product.categories_tags},${product.food_groups}`;
  // Une crème solaire se scanne aussi. Sans groupe d'aliments, il faut une catégorie et des calories.
  const eaten =
    product.food_groups !== "" ||
    (product.categories_tags !== "" && Number(product["energy-kcal_100g"]) > 0);
  const food = eaten && !LEFT_OUT.test(groups) && !POWDER.test(product.product_name);
  const text = food ? label(product) : null;
  // Le même produit a une fiche par format : « Nutella » 400 g et 1 kg n'est proposé qu'une fois.
  const key = text && [...new Set(plain(text))].sort().join(" ");
  if (!key || seen.has(key)) continue;
  seen.add(key);
  const group = product.food_groups.split(",").at(-1).replace("en:", "");
  const aisle = APART.test(product.categories_tags) ? "autres" : (AISLES[group] ?? "autres");
  byAisle.set(aisle, [...(byAisle.get(aisle) ?? []), text]);
}

// Une chute brutale vient d'un export abîmé ou d'un changement de format : on garde l'ancienne table.
const before = await readFile(TARGET, "utf8").then(JSON.parse, (error) => {
  if (error.code !== "ENOENT") throw error;
  return null;
});
if (before && seen.size < before.count * 0.7) {
  throw new Error(`${seen.size} noms au lieu de ${before.count} : table non remplacée.`);
}

const names = Object.fromEntries(
  [...byAisle]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([aisle, labels]) => [aisle, labels.join("|")]),
);
// Sans changement de nom, le fichier reste identique : pas d'enregistrement inutile.
if (!before || JSON.stringify(before.names) !== JSON.stringify(names)) {
  const table = {
    source: "Open Food Facts, https://openfoodfacts.org",
    licence: "ODbL 1.0, https://opendatacommons.org/licenses/odbl/1-0/",
    date: new Date().toISOString().slice(0, 10),
    count: seen.size,
    names,
  };
  await writeFile(TARGET, `${JSON.stringify(table, null, 1)}\n`);
}
console.error(
  `${read} fiches lues, ${products.length} courantes en France, ${seen.size} noms gardés.`,
);
