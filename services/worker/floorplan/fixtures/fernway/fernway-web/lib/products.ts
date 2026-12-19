export async function reserveProduct(id: string) {
  const res = await fetch(`${process.env.NEXT_PUBLIC_FERNWAY_API}/products/${id}/reservations`, { method: 'POST' });
  return res.json();
}
