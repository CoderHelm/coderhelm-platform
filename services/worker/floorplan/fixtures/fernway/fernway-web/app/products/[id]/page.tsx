import { reserveProduct } from '../../../lib/products';

export default function ProductPage({ params }: { params: { id: string } }) {
  return <button onClick={() => reserveProduct(params.id)}>Reserve this product</button>;
}
