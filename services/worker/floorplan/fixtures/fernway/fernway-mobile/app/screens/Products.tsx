import { Button, View } from 'react-native';
import { useNavigation } from '@react-navigation/native';

export default function Products() {
  const navigation = useNavigation();
  return (
    <View>
      <Button title="Product 7" onPress={() => navigation.navigate('ProductDetail', { id: '7' })} />
    </View>
  );
}
