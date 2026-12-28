/**
 * Fabrique `produits.json` : des noms de produits de marque et un rayon, tirés de l'export public
 * d'Open Food Facts, sans image. Et `composition/`, 256 petits fichiers : pour chaque nom, le code-barres, les
 * valeurs pour 100 g ou 100 ml, les ingrédients et les catégories, tels que déclarés. Un nom va toujours dans le même fichier
 * (`shardOf`) : on ne lit que celui-là. Ce dossier est publié, pas enregistré dans le dépôt.
 *
 *   node produits.mjs [export.csv.gz]
 *
 * Sans fichier, l'export du jour est lu sur leur site (1,6 Go), sans être gardé. Leur API n'est pas faite
 * pour cela : ils demandent de passer par l'export.
 */
import { createReadStream } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { createGunzip } from "node:zlib";

const SOURCE = "https://static.openfoodfacts.org/data/en.openfoodfacts.org.products.csv.gz";
const TARGET = new URL("produits.json", import.meta.url);
const DETAILS = new URL("composition/", import.meta.url);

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

/** Colonnes de l'export, pour 100 g ou 100 ml. */
const NUTRITION = {
  kcal: "energy-kcal_100g",
  protein: "proteins_100g",
  carbs: "carbohydrates_100g",
  sugars: "sugars_100g",
  fat: "fat_100g",
  saturated: "saturated-fat_100g",
  fiber: "fiber_100g",
  salt: "salt_100g",
  alcohol: "alcohol_100g",
};
const MAX_INGREDIENTS = 1500;

/** Une valeur absente ou illisible vaut `null`, jamais zéro. */
function measured(text) {
  const value = Number(text);
  return text === "" || !Number.isFinite(value) || value < 0 ? null : Math.round(value * 100) / 100;
}

const ENTITIES = { lt: "<", gt: ">", amp: "&", quot: '"', nbsp: " " };

/** Open Food Facts entoure les allergènes de traits bas. Une liste coupée tromperait : trop longue, elle est omise. */
function listed(text) {
  const clean = oneSpace(
    text
      .replace(/_/g, "")
      .replace(/<[^>]*>/g, " ")
      .replace(/&(lt|gt|amp|quot|nbsp|#0?39);/g, (_, name) => ENTITIES[name] ?? "'"),
  );
  return clean === "" || clean.length > MAX_INGREDIENTS ? null : clean;
}

/** Catégories et ingrédients reconnus par Open Food Facts, sans leur préfixe de langue. */
const tagged = (text) =>
  text
    .split(",")
    .filter((tag) => tag.startsWith("en:"))
    .map((tag) => tag.slice(3));

function details(product) {
  return {
    id: `off:${product.code}`,
    nutrition: Object.fromEntries(
      Object.entries(NUTRITION).map(([name, column]) => [name, measured(product[column])]),
    ),
    ingredients: listed(product.ingredients_text),
    tags: tagged(product.categories_tags),
    ingredientTags: tagged(product.ingredients_tags),
  };
}

/** L'export ne donne les ingrédients que dans une langue, souvent l'anglais, même pour un produit français. */
const IN_FRENCH =
  /(?<!\p{L})(eau|sucre|sel|farine|lait|huile|et|avec|de|du|des|contient|blé|poudre|arômes?|beurre|graisse|légumes?|noix|jus|issue?|biologique|viande|sirop)(?!\p{L})/giu;
const IN_ANOTHER =
  /(?<!\p{L})(water|sugar|salt|wheat|flour|milk|oil|and|with|of|from|contains|powder|wasser|zucker|salz|und|mehl|agua|azúcar|sal|harina|aceite|acqua|zucchero|farina di|olio|suiker|zout|meel|en|van)(?!\p{L})/giu;
const count = (text, pattern) => (text.match(pattern) ?? []).length;

const LOOKUP = "https://world.openfoodfacts.org/api/v2/search";
const BATCH = 100;
/** Leur limite est de dix recherches par minute. */
const PAUSE_MS = 6_500;

const PUBLISHED = "https://alvyn-maker-mn.github.io/produits-du-quotidien/composition/";

/** Les ingrédients de la dernière publication, par code-barres. Aucune publication : aucune reprise. */
async function published() {
  const known = new Map();
  for (let shard = 0; shard < 256; shard += 1) {
    const name = shard.toString(16).padStart(2, "0");
    const answer = await fetch(`${PUBLISHED}${name}.json`).catch(() => null);
    if (!answer?.ok) continue;
    for (const { id, ingredients } of Object.values((await answer.json()).foods))
      if (ingredients) known.set(id, ingredients);
  }
  return known;
}

/** Demande la version française, cent fiches à la fois. Faute de réponse, mieux vaut rien qu'une autre langue. */
async function translate(foods) {
  const doubtful = foods.filter(
    ({ ingredients: text }) => text && count(text, IN_FRENCH) <= count(text, IN_ANOTHER),
  );
  const french = new Map();
  const batches = [];
  for (let from = 0; from < doubtful.length; from += BATCH)
    batches.push(doubtful.slice(from, from + BATCH).map(({ id }) => id.slice(4)));
  let failures = 0;
  // Leur serveur refuse parfois près d'une demande sur deux : elle repasse à la fin. Douze refus de suite, ou
  // vingt-cinq minutes, et on s'arrête là.
  const end = Date.now() + 25 * 60_000;
  while (batches.length > 0 && failures < 12 && Date.now() < end) {
    const codes = batches.shift();
    try {
      const answer = await fetch(
        `${LOOKUP}?code=${codes.join(",")}&fields=code,ingredients_text_fr&page_size=${BATCH}`,
        { headers: { "User-Agent": "liste-de-courses/1.0" }, signal: AbortSignal.timeout(60_000) },
      );
      if (!answer.ok) throw new Error(String(answer.status));
      for (const one of (await answer.json()).products)
        french.set(`off:${one.code}`, listed(one.ingredients_text_fr ?? ""));
      failures = 0;
    } catch (error) {
      failures += 1;
      batches.push(codes);
      if (failures === 12) console.error(`Traduction arrêtée : ${error.message}`);
    }
    await new Promise((resolve) => setTimeout(resolve, PAUSE_MS));
  }
  // Ce qui n'a pas pu être demandé cette semaine garde la version publiée la semaine d'avant.
  if (batches.length > 0) {
    console.error(`${batches.flat().length} fiches non demandées : reprise de la table publiée.`);
    const left = new Set(batches.flat().map((code) => `off:${code}`));
    for (const [id, text] of await published()) if (left.has(id)) french.set(id, text);
  }
  for (const food of doubtful) {
    const text = french.get(food.id) ?? null;
    if (text) food.ingredients = text;
    else if (count(food.ingredients, IN_ANOTHER) > 0) food.ingredients = null;
  }
  const found = doubtful.filter(({ id }) => french.get(id)).length;
  console.error(`${doubtful.length} listes d'ingrédients à traduire, ${found} trouvées en français.`);
}

/** FNV-1a sur les unités UTF-16 du nom, ramené à 256 fichiers : « 00 » à « ff ». */
function shardOf(label) {
  let hash = 0x811c9dc5;
  for (let i = 0; i < label.length; i += 1)
    hash = Math.imul(hash ^ label.charCodeAt(i), 0x01000193) >>> 0;
  return (hash & 0xff).toString(16).padStart(2, "0");
}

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
      "ingredients_text",
      "ingredients_tags",
      ...Object.values(NUTRITION),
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

const missing = ["ingredients_text", "ingredients_tags", ...Object.values(NUTRITION)].filter((c) => !columns.includes(c));
if (missing.length > 0) throw new Error(`Colonnes disparues de l'export : ${missing.join(", ")}`);

const byAisle = new Map();
const shards = new Map();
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
  const shard = shardOf(text);
  shards.set(shard, { ...shards.get(shard), [text]: details(product) });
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
await translate([...shards.values()].flatMap((foods) => Object.values(foods)));
await rm(DETAILS, { recursive: true, force: true });
await mkdir(DETAILS, { recursive: true });
for (const [shard, foods] of shards)
  await writeFile(new URL(`${shard}.json`, DETAILS), JSON.stringify({ foods }));
console.error(
  `${read} fiches lues, ${products.length} courantes en France, ${seen.size} noms gardés.`,
);
