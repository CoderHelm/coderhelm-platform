import { createNativeStackNavigator } from '@react-navigation/native-stack';
import { useSession } from '../lib/session';
import SignIn from '../screens/SignIn';
import Products from '../screens/Products';
import ProductDetail from '../screens/ProductDetail';

const Stack = createNativeStackNavigator();

export default function RootNavigator() {
  const { user } = useSession();
  return (
    <Stack.Navigator>
      {!user ? (
        <Stack.Screen name="SignIn" component={SignIn} />
      ) : (
        <>
          <Stack.Screen name="Products" component={Products} />
          <Stack.Screen name="ProductDetail" component={ProductDetail} />
        </>
      )}
    </Stack.Navigator>
  );
}
