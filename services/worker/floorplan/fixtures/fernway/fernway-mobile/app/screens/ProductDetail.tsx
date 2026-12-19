import { Button } from 'react-native';
import { apiPost } from '../lib/api';

export default function ProductDetail({ route }: { route: { params: { id: string } } }) {
  const { id } = route.params;
  return <Button title="Reserve" onPress={() => apiPost(`/products/${id}/reservations`, {})} />;
}
