const PARCELWAY_API_URL = process.env.PARCELWAY_API_URL;

async function parcelAt(product) {
  const res = await fetch(`${PARCELWAY_API_URL}/parcels?product=${product}`);
  return res.json();
}

module.exports = { parcelAt };
